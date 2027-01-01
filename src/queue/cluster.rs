use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot};

use crate::id::TenantId;
use crate::raft::queue_sm::{ApplyError, QueueCommand, QueueResponse};

pub const QUEUE_RPC_WIRE_VERSION: u8 = 1;

#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum QueueRpcBody {
    Forward(QueueCommand),
    ForwardReply(Result<QueueResponse, ApplyError>),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QueueRpcEnvelope {
    pub version: u8,
    pub correlation_id: u64,
    pub from_node: String,
    pub is_response: bool,
    pub body: QueueRpcBody,
}

impl QueueRpcEnvelope {
    pub fn request(from: &str, id: u64, body: QueueRpcBody) -> Self {
        Self {
            version: QUEUE_RPC_WIRE_VERSION,
            correlation_id: id,
            from_node: from.to_string(),
            is_response: false,
            body,
        }
    }

    pub fn response(from: &str, id: u64, body: QueueRpcBody) -> Self {
        Self {
            version: QUEUE_RPC_WIRE_VERSION,
            correlation_id: id,
            from_node: from.to_string(),
            is_response: true,
            body,
        }
    }

    // Self-describing JSON: forwarded `Enqueue` commands carry a
    // `serde_json::Value` payload that bincode cannot round-trip.
    pub fn encode(&self) -> Result<Vec<u8>, serde_json::Error> {
        serde_json::to_vec(self)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, serde_json::Error> {
        use serde::de::Error as _;
        let env: Self = serde_json::from_slice(bytes)?;
        if env.version != QUEUE_RPC_WIRE_VERSION {
            return Err(serde_json::Error::custom(format!(
                "unsupported queue rpc version {}",
                env.version
            )));
        }
        Ok(env)
    }
}

pub fn encode_wake(tenant: TenantId, queue: &str) -> Vec<u8> {
    let name = queue.as_bytes();
    let mut buf = Vec::with_capacity(8 + 2 + name.len());
    buf.extend_from_slice(&tenant.0.to_le_bytes());
    buf.extend_from_slice(&(name.len() as u16).to_le_bytes());
    buf.extend_from_slice(name);
    buf
}

pub fn decode_wake(payload: &[u8]) -> Option<(TenantId, String)> {
    if payload.len() < 10 {
        return None;
    }
    let tenant = TenantId(i64::from_le_bytes(payload[0..8].try_into().ok()?));
    let len = u16::from_le_bytes(payload[8..10].try_into().ok()?) as usize;
    if payload.len() != 10 + len {
        return None;
    }
    let name = std::str::from_utf8(&payload[10..10 + len])
        .ok()?
        .to_string();
    Some((tenant, name))
}

#[derive(Default)]
pub struct QueueRpcPending {
    next_id: AtomicU64,
    waiters: Mutex<HashMap<u64, oneshot::Sender<Result<QueueRpcEnvelope, ()>>>>,
}

impl QueueRpcPending {
    pub fn next_correlation(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    pub fn register(&self, id: u64, tx: oneshot::Sender<Result<QueueRpcEnvelope, ()>>) {
        self.waiters
            .lock()
            .expect("queue rpc pending")
            .insert(id, tx);
    }

    pub fn forget(&self, id: u64) {
        self.waiters.lock().expect("queue rpc pending").remove(&id);
    }

    pub fn fail(&self, id: u64) {
        if let Some(tx) = self.waiters.lock().expect("queue rpc pending").remove(&id) {
            let _ = tx.send(Err(()));
        }
    }

    pub fn complete_response(&self, env: QueueRpcEnvelope) -> bool {
        if !env.is_response {
            return false;
        }
        if let Some(tx) = self
            .waiters
            .lock()
            .expect("queue rpc pending")
            .remove(&env.correlation_id)
        {
            let _ = tx.send(Ok(env));
            true
        } else {
            false
        }
    }
}

#[allow(clippy::large_enum_variant)]
pub enum QueueToMesh {
    Rpc {
        peer: String,
        envelope: QueueRpcEnvelope,
    },
    Wake {
        tenant: TenantId,
        queue: String,
    },
}

#[derive(Clone)]
pub struct QueueClusterLanes {
    pub node_id: String,
    pub to_mesh: mpsc::Sender<QueueToMesh>,
    pub pending: Arc<QueueRpcPending>,
}

pub struct QueueRpcInbound {
    pub envelope: QueueRpcEnvelope,
    pub reply: oneshot::Sender<QueueRpcEnvelope>,
}

pub struct QueueWakeInbound {
    pub tenant: TenantId,
    pub queue: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::id::UlidGenerator;

    #[test]
    fn queue_rpc_envelope_round_trip() {
        let cmd = QueueCommand::Enqueue {
            tenant: TenantId(5),
            queue: "jobs".into(),
            job_id: UlidGenerator::new().generate(),
            payload: serde_json::json!({"x": 1}),
            schedule_at_ms: None,
            now_ms: 123,
        };
        let env = QueueRpcEnvelope::request("node-2", 11, QueueRpcBody::Forward(cmd));
        let bytes = env.encode().expect("encode");
        let back = QueueRpcEnvelope::decode(&bytes).expect("decode");
        assert_eq!(back.correlation_id, 11);
        assert!(!back.is_response);
        assert!(matches!(
            back.body,
            QueueRpcBody::Forward(QueueCommand::Enqueue { .. })
        ));
    }

    #[test]
    fn queue_rpc_reply_round_trip() {
        let env = QueueRpcEnvelope::response(
            "node-1",
            11,
            QueueRpcBody::ForwardReply(Err(ApplyError::LeaseMismatch)),
        );
        let bytes = env.encode().expect("encode");
        let back = QueueRpcEnvelope::decode(&bytes).expect("decode");
        assert!(back.is_response);
        assert!(matches!(
            back.body,
            QueueRpcBody::ForwardReply(Err(ApplyError::LeaseMismatch))
        ));
    }

    #[test]
    fn forwarded_claim_ack_round_trip_preserves_lease_token() {
        let job_id = UlidGenerator::new().generate();
        let claim = QueueCommand::Claim {
            tenant: TenantId(3),
            queue: "jobs".into(),
            worker_id: "w1".into(),
            batch: 1,
            now_ms: 10,
        };
        let env = QueueRpcEnvelope::request("node-2", 7, QueueRpcBody::Forward(claim));
        let back = QueueRpcEnvelope::decode(&env.encode().unwrap()).unwrap();
        assert!(matches!(
            back.body,
            QueueRpcBody::Forward(QueueCommand::Claim { .. })
        ));

        let ack = QueueCommand::Ack {
            tenant: TenantId(3),
            queue: "jobs".into(),
            job_id,
            worker_id: "w1".into(),
            lease_token: 42,
            result: None,
            now_ms: 11,
        };
        let env = QueueRpcEnvelope::request("node-2", 8, QueueRpcBody::Forward(ack));
        let back = QueueRpcEnvelope::decode(&env.encode().unwrap()).unwrap();
        match back.body {
            QueueRpcBody::Forward(QueueCommand::Ack { lease_token, .. }) => {
                assert_eq!(lease_token, 42);
            }
            other => panic!("expected forwarded ack, got {other:?}"),
        }
    }

    #[test]
    fn wake_round_trip() {
        let raw = encode_wake(TenantId(-9), "orders.high");
        let (tenant, queue) = decode_wake(&raw).expect("decode");
        assert_eq!(tenant, TenantId(-9));
        assert_eq!(queue, "orders.high");
        assert!(decode_wake(&raw[..5]).is_none());
    }
}
