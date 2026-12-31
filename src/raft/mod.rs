//! Raft groups: Group 0 meta, Group 1 queue shard.

pub mod cluster;
pub mod log_store;
pub mod meta_machine;
pub mod meta_sm;
pub mod node;
pub mod queue_machine;
pub mod queue_sm;
pub mod rpc;

openraft::declare_raft_types!(
    pub MetaRaftConfig:
        D = meta_sm::MetaCommand,
        R = meta_sm::MetaResponse,
        Node = openraft::NodeInfo,
);

openraft::declare_raft_types!(
    pub QueueRaftConfig:
        D = queue_sm::QueueCommand,
        R = queue_sm::QueueRaftResponse,
        Node = openraft::NodeInfo,
);

pub type MetaRaft = openraft::Raft<MetaRaftConfig, meta_machine::MetaStateMachine>;
pub type QueueRaft = openraft::Raft<QueueRaftConfig, queue_machine::QueueStateMachine>;
