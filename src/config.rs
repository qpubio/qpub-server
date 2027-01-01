//! Process environment for the standalone and cluster server.

use std::net::IpAddr;
use std::path::PathBuf;

use std::net::SocketAddr;

use crate::mesh::types::SeedSpec;

/// How the fjall Raft log flushes to disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FsyncMode {
    Full,
    Plain,
}

/// JWT signing and lifetime (mirrors `internal/config/auth/token.go`).
#[derive(Clone, Debug)]
pub struct TokenConfig {
    pub signing_method: String,
    pub api_key_duration_secs: u64,
    pub api_key_max_duration_secs: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClusterMode {
    Standalone,
    Cluster,
}

/// Mesh listeners and identity when `cluster_mode == Cluster`.
#[derive(Clone, Debug)]
pub struct MeshRuntimeConfig {
    pub node_id: String,
    pub bind_ip: IpAddr,
    pub advertise_ip: IpAddr,
    pub port_mesh_tcp: u16,
    pub port_mesh_udp: u16,
    pub seeds: Vec<SeedSpec>,
    pub tls_insecure: bool,
    /// When true, this node initializes Group 0 as the first voter.
    pub bootstrap: bool,
}

/// Listener ports and the control-plane token.
#[derive(Clone, Debug)]
pub struct Config {
    pub cluster_mode: ClusterMode,
    pub mesh: Option<MeshRuntimeConfig>,
    pub port_control: u16,
    pub port_rest: u16,
    pub port_websocket: u16,
    pub control_token: String,
    pub hash_length: usize,
    pub data_dir: PathBuf,
    pub fsync: FsyncMode,
    pub token: TokenConfig,
    pub queue_shards: usize,
    pub raft_replicas: usize,
}

impl Config {
    pub fn queue_shard_count(&self) -> usize {
        match self.cluster_mode {
            ClusterMode::Standalone => 1,
            ClusterMode::Cluster => self.queue_shards.max(1),
        }
    }

    pub fn pin_queue_layout(&self) -> Result<(), String> {
        if self.cluster_mode == ClusterMode::Cluster && self.raft_replicas > 3 {
            return Err(format!(
                "RAFT_REPLICAS={} is above the cluster cap of 3",
                self.raft_replicas
            ));
        }
        std::fs::create_dir_all(&self.data_dir).map_err(|e| format!("data dir: {e}"))?;
        let path = self.data_dir.join("queue-layout");
        let mode = match self.cluster_mode {
            ClusterMode::Standalone => "standalone",
            ClusterMode::Cluster => "cluster",
        };
        let shards = self.queue_shard_count();
        let body = format!("mode={mode}\nshards={shards}\n");
        if path.exists() {
            let existing =
                std::fs::read_to_string(&path).map_err(|e| format!("queue-layout: {e}"))?;
            if existing != body {
                return Err(format!(
                    "queue-layout mismatch in {}: stored {:?}, current {:?}",
                    path.display(),
                    existing.trim(),
                    body.trim()
                ));
            }
            return Ok(());
        }
        if data_dir_has_raft_groups(&self.data_dir) {
            return Err(format!(
                "queue-layout missing in {} but raft groups already exist",
                self.data_dir.display()
            ));
        }
        let tmp = self.data_dir.join("queue-layout.tmp");
        std::fs::write(&tmp, &body).map_err(|e| format!("queue-layout: {e}"))?;
        std::fs::rename(&tmp, &path).map_err(|e| format!("queue-layout: {e}"))
    }
}

impl Config {
    /// Reads `PORT_CONTROL_API`, `PORT_REST_API`, `PORT_WEBSOCKET`, and
    /// `CONTROL_API_TOKEN`. Empty token means the control API is open.
    pub fn from_env() -> Self {
        let cluster_mode = match std::env::var("CLUSTER_MODE")
            .unwrap_or_else(|_| "standalone".into())
            .to_ascii_lowercase()
            .as_str()
        {
            "cluster" => ClusterMode::Cluster,
            _ => ClusterMode::Standalone,
        };

        let bind_ip = std::env::var("BIND_IP")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(IpAddr::from([127, 0, 0, 1]));
        let advertise_ip = std::env::var("ADVERTISE_IP")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(bind_ip);

        let mesh = if cluster_mode == ClusterMode::Cluster {
            let node_id =
                std::env::var("NODE_ID").unwrap_or_else(|_| format!("node-{}", std::process::id()));
            let seeds_raw = std::env::var("SEEDS").unwrap_or_default();
            Some(MeshRuntimeConfig {
                node_id,
                bind_ip,
                advertise_ip,
                port_mesh_tcp: port("PORT_MESH_TCP", 8151),
                port_mesh_udp: port("PORT_MESH_UDP", 8152),
                seeds: parse_seeds(&seeds_raw),
                tls_insecure: env_bool("MESH_TLS_INSECURE", true),
                bootstrap: env_bool("CLUSTER_BOOTSTRAP", false),
            })
        } else {
            None
        };

        Self {
            cluster_mode,
            mesh,
            port_control: port("PORT_CONTROL_API", 8091),
            port_rest: port("PORT_REST_API", 8111),
            port_websocket: port("PORT_WEBSOCKET", 8131),
            control_token: std::env::var("CONTROL_API_TOKEN").unwrap_or_default(),
            hash_length: std::env::var("HASHID_LENGTH")
                .ok()
                .and_then(|s| s.parse().ok())
                .filter(|n| *n > 0)
                .unwrap_or(11),
            data_dir: std::env::var("DATA_DIR")
                .map(PathBuf::from)
                .unwrap_or_else(|_| PathBuf::from("data")),
            fsync: match std::env::var("FSYNC")
                .unwrap_or_else(|_| "full".into())
                .to_ascii_lowercase()
                .as_str()
            {
                "plain" => FsyncMode::Plain,
                _ => FsyncMode::Full,
            },
            token: TokenConfig {
                signing_method: std::env::var("TOKEN_SIGNING_METHOD")
                    .unwrap_or_else(|_| "HS256".into()),
                api_key_duration_secs: env_u64("TOKEN_API_KEY_DURATION_SECS", 3600),
                api_key_max_duration_secs: env_u64("TOKEN_API_KEY_MAX_DURATION_SECS", 86400),
            },
            queue_shards: std::env::var("QUEUE_SHARDS")
                .ok()
                .and_then(|s| s.parse().ok())
                .filter(|n| *n > 0)
                .unwrap_or(8),
            raft_replicas: std::env::var("RAFT_REPLICAS")
                .ok()
                .and_then(|s| s.parse().ok())
                .filter(|n| *n > 0)
                .unwrap_or(3),
        }
    }
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|n| *n > 0)
        .unwrap_or(default)
}

fn parse_seeds(raw: &str) -> Vec<SeedSpec> {
    raw.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .filter_map(parse_one_seed)
        .collect()
}

fn parse_one_seed(s: &str) -> Option<SeedSpec> {
    let (node_part, addr_part) = if let Some((id, rest)) = s.split_once('@') {
        (Some(id.to_string()), rest)
    } else {
        (None, s)
    };
    let parts: Vec<&str> = addr_part.split(':').collect();
    match parts.as_slice() {
        [host, udp, tcp] => {
            let swim_addr: SocketAddr = format!("{host}:{udp}").parse().ok()?;
            let mesh_tcp_addr: SocketAddr = format!("{host}:{tcp}").parse().ok()?;
            Some(SeedSpec {
                node_id: node_part,
                swim_addr,
                mesh_tcp_addr,
            })
        }
        [host, port] => {
            let swim_addr: SocketAddr = format!("{host}:{port}").parse().ok()?;
            let tcp_port: u16 = port.parse().ok()?;
            let mesh_tcp_addr: SocketAddr = format!("{host}:{}", tcp_port.saturating_add(1))
                .parse()
                .ok()?;
            Some(SeedSpec {
                node_id: node_part,
                swim_addr,
                mesh_tcp_addr,
            })
        }
        _ => None,
    }
}

fn env_bool(name: &str, default: bool) -> bool {
    std::env::var(name)
        .ok()
        .map(|s| matches!(s.to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
        .unwrap_or(default)
}

fn data_dir_has_raft_groups(dir: &std::path::Path) -> bool {
    dir.join("group-0").exists() || dir.join("group-1").exists()
}

fn port(name: &str, default: u16) -> u16 {
    std::env::var(name)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(dir: PathBuf, mode: ClusterMode, shards: usize) -> Config {
        Config {
            cluster_mode: mode,
            mesh: None,
            port_control: 1,
            port_rest: 1,
            port_websocket: 1,
            control_token: String::new(),
            hash_length: 11,
            data_dir: dir,
            fsync: FsyncMode::Plain,
            token: TokenConfig {
                signing_method: "HS256".into(),
                api_key_duration_secs: 1,
                api_key_max_duration_secs: 1,
            },
            queue_shards: shards,
            raft_replicas: 3,
        }
    }

    #[test]
    fn pin_queue_layout_refuses_shard_or_mode_mismatch() {
        let dir = tempfile::tempdir().unwrap();
        let cluster = cfg(dir.path().to_path_buf(), ClusterMode::Cluster, 4);
        cluster.pin_queue_layout().unwrap();
        cluster.pin_queue_layout().unwrap();
        let other_k = cfg(dir.path().to_path_buf(), ClusterMode::Cluster, 8);
        assert!(other_k.pin_queue_layout().is_err());
        let standalone = cfg(dir.path().to_path_buf(), ClusterMode::Standalone, 8);
        assert!(standalone.pin_queue_layout().is_err());
    }

    #[test]
    fn pin_queue_layout_refuses_existing_groups_without_file() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("group-1")).unwrap();
        let cluster = cfg(dir.path().to_path_buf(), ClusterMode::Cluster, 4);
        assert!(cluster.pin_queue_layout().is_err());
        assert!(!dir.path().join("queue-layout").exists());
    }
}
