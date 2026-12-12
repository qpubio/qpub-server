//! Process environment for the standalone server.

use std::path::PathBuf;

/// How the fjall Raft log flushes to disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FsyncMode {
    Full,
    Plain,
}

/// Listener ports and the control-plane token.
#[derive(Clone, Debug)]
pub struct Config {
    pub port_control: u16,
    pub port_rest: u16,
    pub port_websocket: u16,
    pub control_token: String,
    pub hash_length: usize,
    pub data_dir: PathBuf,
    pub fsync: FsyncMode,
}

impl Config {
    /// Reads `PORT_CONTROL_API`, `PORT_REST_API`, `PORT_WEBSOCKET`, and
    /// `CONTROL_API_TOKEN`. Empty token means the control API is open.
    pub fn from_env() -> Self {
        Self {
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
        }
    }
}

fn port(name: &str, default: u16) -> u16 {
    std::env::var(name)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}
