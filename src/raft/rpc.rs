//! Mesh `OP_RAFT_RPC` payloads for Group 0 (meta) openraft and control forward.

use openraft::raft::{AppendEntriesRequest, StreamAppendResult, VoteRequest, VoteResponse};
use openraft::type_config::alias::{SnapshotMetaOf, VoteOf};
use serde::{Deserialize, Serialize};

use super::meta_sm::{ApplyError, ApplyOutcome, MetaCommand};
use super::MetaRaftConfig;

pub const RPC_WIRE_VERSION: u8 = 1;

/// Raft + control operations carried inside `FrameType::OpRaftRpc`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum RaftMeshCall {
    AppendEntries(AppendEntriesRequest<MetaRaftConfig>),
    AppendEntriesReply(StreamAppendResult<MetaRaftConfig>),
    Vote(VoteRequest<MetaRaftConfig>),
    VoteReply(Result<VoteResponse<MetaRaftConfig>, StreamVoteError>),
    InstallSnapshot {
        vote: VoteOf<MetaRaftConfig>,
        meta: SnapshotMetaOf<MetaRaftConfig>,
        data: Vec<u8>,
    },
    InstallSnapshotReply(Result<(), StreamSnapshotError>),
    ForwardMeta {
        cmd: MetaCommand,
    },
    ForwardMetaReply(Result<ApplyOutcome, ApplyError>),
}

/// Serializable vote failure (mirrors common `RaftError` cases on wire).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum StreamVoteError {
    HigherVote,
    Other(String),
}

/// Serializable snapshot install failure.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum StreamSnapshotError {
    VoteMismatch,
    Other(String),
}

/// Request/response envelope with correlation id.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OpRaftRpcEnvelope {
    pub version: u8,
    pub correlation_id: u64,
    pub from_node: String,
    pub is_response: bool,
    pub body: RaftMeshCall,
}

impl OpRaftRpcEnvelope {
    pub fn request(from: &str, id: u64, body: RaftMeshCall) -> Self {
        Self {
            version: RPC_WIRE_VERSION,
            correlation_id: id,
            from_node: from.to_string(),
            is_response: false,
            body,
        }
    }

    pub fn response(from: &str, id: u64, body: RaftMeshCall) -> Self {
        Self {
            version: RPC_WIRE_VERSION,
            correlation_id: id,
            from_node: from.to_string(),
            is_response: true,
            body,
        }
    }

    pub fn encode(&self) -> Result<Vec<u8>, bincode::Error> {
        bincode::serialize(self)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, bincode::Error> {
        let env: Self = bincode::deserialize(bytes)?;
        if env.version != RPC_WIRE_VERSION {
            return Err(bincode::Error::new(bincode::ErrorKind::Custom(format!(
                "unsupported raft rpc version {}",
                env.version
            ))));
        }
        Ok(env)
    }
}

/// Stable openraft node id from SWIM `node_id`.
pub fn raft_node_id(node_id: &str) -> u64 {
    use xxhash_rust::xxh64::xxh64;
    let h = xxh64(node_id.as_bytes(), 0);
    if h == 0 {
        1
    } else {
        h
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use openraft::Vote;

    #[test]
    fn envelope_round_trip() {
        let vote = VoteRequest {
            vote: Vote::new(1, raft_node_id("node-1")),
            last_log_id: None,
            leadership_transfer_from: None,
        };
        let env = OpRaftRpcEnvelope::request("node-1", 42, RaftMeshCall::Vote(vote.clone()));
        let bytes = env.encode().expect("encode");
        let back = OpRaftRpcEnvelope::decode(&bytes).expect("decode");
        assert_eq!(back.correlation_id, 42);
        assert!(!back.is_response);
        match back.body {
            RaftMeshCall::Vote(v) => assert_eq!(v.vote, vote.vote),
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn forward_meta_round_trip() {
        let env = OpRaftRpcEnvelope::response(
            "node-2",
            9,
            RaftMeshCall::ForwardMetaReply(Ok(ApplyOutcome::Ack)),
        );
        let bytes = env.encode().expect("encode");
        let back = OpRaftRpcEnvelope::decode(&bytes).expect("decode");
        assert!(back.is_response);
        match back.body {
            RaftMeshCall::ForwardMetaReply(Ok(ApplyOutcome::Ack)) => {}
            other => panic!("unexpected {other:?}"),
        }
    }
}
