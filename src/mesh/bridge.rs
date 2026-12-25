//! Main-thread API for cluster pub/sub over the mesh.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use tokio::sync::mpsc;

use crate::id::TenantId;

use super::interest::RemoteInterest;
use super::metrics::MeshMetrics;

/// Commands handled on the mesh thread (debounce + TCP send).
#[derive(Debug)]
pub enum MeshCommand {
    LocalSub { tenant: TenantId, pattern: String },
    LocalUnsub { tenant: TenantId, pattern: String },
    OpMsgToPeers { peer: String, wire: Vec<u8> },
}

/// Inbound `OP_MSG` delivered to the WebSocket runtime.
#[derive(Debug)]
pub struct InboundMeshMsg {
    pub tenant: TenantId,
    pub channel: String,
    pub frame: bytes::Bytes,
}

#[derive(Clone)]
pub struct MeshCluster {
    pub(crate) remote: Arc<Mutex<RemoteInterest>>,
    pub(crate) metrics: Arc<MeshMetrics>,
    pub(crate) cmd_tx: mpsc::UnboundedSender<MeshCommand>,
}

impl MeshCluster {
    pub fn on_local_sub(&self, tenant: TenantId, pattern: &str) {
        let _ = self.cmd_tx.send(MeshCommand::LocalSub {
            tenant,
            pattern: pattern.to_string(),
        });
    }

    pub fn on_local_unsub(&self, tenant: TenantId, pattern: &str) {
        let _ = self.cmd_tx.send(MeshCommand::LocalUnsub {
            tenant,
            pattern: pattern.to_string(),
        });
    }

    pub fn peers_for_channel(&self, tenant: TenantId, channel: &str) -> HashSet<String> {
        self.remote
            .lock()
            .expect("remote interest")
            .peers_for_channel(tenant, channel)
    }

    pub fn send_msg_to_peers(&self, peers: HashSet<String>, wire: Vec<u8>) {
        for peer in peers {
            let _ = self.cmd_tx.send(MeshCommand::OpMsgToPeers {
                peer,
                wire: wire.clone(),
            });
        }
    }

    pub fn metrics_json(&self) -> serde_json::Value {
        self.metrics.snapshot()
    }
}
