use openraft::raft::{
    AppendEntriesRequest, StreamAppendResult, TransferLeaderRequest, TransferLeaderResponse,
    VoteRequest, VoteResponse,
};
use openraft::type_config::alias::{SnapshotMetaOf, VoteOf};
use serde::{Deserialize, Serialize};

use super::meta_sm::{ApplyError, ApplyOutcome, MetaCommand};
use super::{MetaRaftConfig, QueueRaftConfig};

pub const RPC_WIRE_VERSION: u8 = 2;

pub const GROUP_META: u64 = 0;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum RaftRpcBody {
    Meta(RaftMeshCall),
    Queue(QueueRaftCall),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum RaftMeshCall {
    AppendEntries(AppendEntriesRequest<MetaRaftConfig>),
    AppendEntriesReply(StreamAppendResult<MetaRaftConfig>),
    AppendEntriesFatal(String),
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

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum QueueRaftCall {
    AppendEntries(AppendEntriesRequest<QueueRaftConfig>),
    AppendEntriesReply(StreamAppendResult<QueueRaftConfig>),
    AppendEntriesFatal(String),
    Vote(VoteRequest<QueueRaftConfig>),
    VoteReply(Result<VoteResponse<QueueRaftConfig>, StreamVoteError>),
    InstallSnapshot {
        vote: VoteOf<QueueRaftConfig>,
        meta: SnapshotMetaOf<QueueRaftConfig>,
        data: Vec<u8>,
    },
    InstallSnapshotReply(Result<(), StreamSnapshotError>),
    TransferLeader(TransferLeaderRequest<QueueRaftConfig>),
    TransferLeaderReply(TransferLeaderResponse<QueueRaftConfig>),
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

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OpRaftRpcEnvelope {
    pub version: u8,
    pub group_id: u64,
    pub correlation_id: u64,
    pub from_node: String,
    pub is_response: bool,
    pub body: RaftRpcBody,
}

impl OpRaftRpcEnvelope {
    pub fn meta_request(from: &str, id: u64, body: RaftMeshCall) -> Self {
        Self::new(GROUP_META, from, id, false, RaftRpcBody::Meta(body))
    }

    pub fn meta_response(from: &str, id: u64, body: RaftMeshCall) -> Self {
        Self::new(GROUP_META, from, id, true, RaftRpcBody::Meta(body))
    }

    pub fn queue_request(from: &str, id: u64, group_id: u64, body: QueueRaftCall) -> Self {
        Self::new(group_id, from, id, false, RaftRpcBody::Queue(body))
    }

    pub fn queue_response(from: &str, id: u64, group_id: u64, body: QueueRaftCall) -> Self {
        Self::new(group_id, from, id, true, RaftRpcBody::Queue(body))
    }

    fn new(group_id: u64, from: &str, id: u64, is_response: bool, body: RaftRpcBody) -> Self {
        Self {
            version: RPC_WIRE_VERSION,
            group_id,
            correlation_id: id,
            from_node: from.to_string(),
            is_response,
            body,
        }
    }

    // MessagePack: queue replication carries `serde_json::Value` job payloads,
    // which bincode cannot deserialize.
    pub fn encode(&self) -> Result<Vec<u8>, rmp_serde::encode::Error> {
        rmp_serde::to_vec(self)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, rmp_serde::decode::Error> {
        use serde::de::Error as _;
        let env: Self = rmp_serde::from_slice(bytes)?;
        if env.version != RPC_WIRE_VERSION {
            return Err(rmp_serde::decode::Error::custom(format!(
                "unsupported raft rpc version {}",
                env.version
            )));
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
    fn meta_envelope_round_trip() {
        let vote = VoteRequest {
            vote: Vote::new(1, raft_node_id("node-1")),
            last_log_id: None,
            leadership_transfer_from: None,
        };
        let env = OpRaftRpcEnvelope::meta_request("node-1", 42, RaftMeshCall::Vote(vote.clone()));
        let bytes = env.encode().expect("encode");
        let back = OpRaftRpcEnvelope::decode(&bytes).expect("decode");
        assert_eq!(back.correlation_id, 42);
        assert_eq!(back.group_id, GROUP_META);
        assert!(!back.is_response);
        match back.body {
            RaftRpcBody::Meta(RaftMeshCall::Vote(v)) => assert_eq!(v.vote, vote.vote),
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn forward_meta_round_trip() {
        let env = OpRaftRpcEnvelope::meta_response(
            "node-2",
            9,
            RaftMeshCall::ForwardMetaReply(Ok(ApplyOutcome::Ack)),
        );
        let bytes = env.encode().expect("encode");
        let back = OpRaftRpcEnvelope::decode(&bytes).expect("decode");
        assert!(back.is_response);
        match back.body {
            RaftRpcBody::Meta(RaftMeshCall::ForwardMetaReply(Ok(ApplyOutcome::Ack))) => {}
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn queue_envelope_round_trip_carries_group() {
        let vote = VoteRequest {
            vote: Vote::new(3, raft_node_id("node-3")),
            last_log_id: None,
            leadership_transfer_from: None,
        };
        let env = OpRaftRpcEnvelope::queue_request("node-3", 7, 5, QueueRaftCall::Vote(vote));
        let bytes = env.encode().expect("encode");
        let back = OpRaftRpcEnvelope::decode(&bytes).expect("decode");
        assert_eq!(back.group_id, 5);
        assert!(matches!(
            back.body,
            RaftRpcBody::Queue(QueueRaftCall::Vote(_))
        ));
    }

    #[test]
    fn queue_transfer_leader_round_trip() {
        let req = TransferLeaderRequest::new(
            Vote::new(2, raft_node_id("node-1")),
            raft_node_id("node-2"),
            None,
        );
        let env =
            OpRaftRpcEnvelope::queue_request("node-1", 11, 3, QueueRaftCall::TransferLeader(req));
        let bytes = env.encode().expect("encode");
        let back = OpRaftRpcEnvelope::decode(&bytes).expect("decode");
        match back.body {
            RaftRpcBody::Queue(QueueRaftCall::TransferLeader(got)) => {
                assert_eq!(*got.to_node_id(), raft_node_id("node-2"));
            }
            other => panic!("expected transfer, got {other:?}"),
        }
    }
}
