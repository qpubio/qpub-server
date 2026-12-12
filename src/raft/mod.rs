//! Group 0 meta replicated through openraft.

pub mod log_store;
pub mod meta_machine;
pub mod meta_sm;
pub mod node;

openraft::declare_raft_types!(
    pub MetaRaftConfig:
        D = meta_sm::MetaCommand,
        R = meta_sm::MetaResponse,
        Node = openraft::NodeInfo,
);

pub type MetaRaft = openraft::Raft<MetaRaftConfig, meta_machine::MetaStateMachine>;
