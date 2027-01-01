use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use tokio::sync::{mpsc, oneshot};

use crate::raft::rpc::OpRaftRpcEnvelope;

#[derive(Clone)]
pub struct RaftMeshLanes {
    pub to_mesh: mpsc::Sender<RpcToMesh>,
}

pub enum RpcToMesh {
    Send {
        peer: String,
        envelope: OpRaftRpcEnvelope,
    },
}

pub struct RpcToRaft {
    pub from_peer: String,
    pub envelope: OpRaftRpcEnvelope,
    pub reply: oneshot::Sender<OpRaftRpcEnvelope>,
}

#[derive(Default)]
pub struct RaftInboundRouter {
    groups: Mutex<HashMap<u64, mpsc::Sender<RpcToRaft>>>,
}

impl RaftInboundRouter {
    pub fn register(&self, group_id: u64, tx: mpsc::Sender<RpcToRaft>) {
        self.groups
            .lock()
            .expect("raft inbound router")
            .insert(group_id, tx);
    }

    pub fn sender_for(&self, group_id: u64) -> Option<mpsc::Sender<RpcToRaft>> {
        self.groups
            .lock()
            .expect("raft inbound router")
            .get(&group_id)
            .cloned()
    }
}

#[derive(Default)]
pub struct RaftRpcPending {
    next_id: AtomicU64,
    waiters: Mutex<HashMap<u64, oneshot::Sender<Result<OpRaftRpcEnvelope, ()>>>>,
}

impl RaftRpcPending {
    pub fn next_correlation(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    pub fn register(&self, id: u64, tx: oneshot::Sender<Result<OpRaftRpcEnvelope, ()>>) {
        self.waiters
            .lock()
            .expect("raft rpc pending")
            .insert(id, tx);
    }

    pub fn forget(&self, id: u64) {
        self.waiters.lock().expect("raft rpc pending").remove(&id);
    }

    pub fn fail(&self, id: u64) {
        if let Some(tx) = self.waiters.lock().expect("raft rpc pending").remove(&id) {
            let _ = tx.send(Err(()));
        }
    }

    pub fn complete_response(&self, env: OpRaftRpcEnvelope) -> bool {
        if !env.is_response {
            return false;
        }
        if let Some(tx) = self
            .waiters
            .lock()
            .expect("raft rpc pending")
            .remove(&env.correlation_id)
        {
            let _ = tx.send(Ok(env));
            true
        } else {
            false
        }
    }
}

pub fn channels() -> (RaftMeshLanes, mpsc::Receiver<RpcToMesh>) {
    let (to_mesh_tx, to_mesh_rx) = mpsc::channel(256);
    (
        RaftMeshLanes {
            to_mesh: to_mesh_tx,
        },
        to_mesh_rx,
    )
}
