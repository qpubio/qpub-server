//! Single-node Group 0 Raft (R=1).

use std::collections::BTreeMap;
use std::future::Future;
use std::io::Cursor;
use std::path::Path;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;

use arc_swap::ArcSwap;
use openraft::errors::{
    InitializeError, RPCError, RaftError, ReplicationClosed, StreamingError, Unreachable,
};
use openraft::network::v2::RaftNetworkV2;
use openraft::network::RPCOption;
use openraft::network::RaftNetworkFactory;
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, VoteRequest, VoteResponse,
};
use openraft::type_config::alias::SnapshotOf;
use openraft::type_config::alias::VoteOf;
use openraft::AnyError;
use openraft::Config;
use openraft::Membership;
use openraft::NodeInfo;
use openraft::Raft;

use crate::config::FsyncMode;

use super::log_store::LogStore;
use super::meta_machine::MetaStateMachine;
use super::meta_sm::{Meta, MetaStore};
use super::MetaRaftConfig;

const NODE_ID: u64 = 1;

pub struct StandaloneNetwork;

pub struct StandaloneNetworkFactory;

impl RaftNetworkFactory<MetaRaftConfig> for StandaloneNetworkFactory {
    type Network = StandaloneNetwork;

    async fn new_client(&mut self, _target: u64, _node: &NodeInfo) -> Self::Network {
        StandaloneNetwork
    }
}

impl RaftNetworkV2<MetaRaftConfig> for StandaloneNetwork {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn append_entries(
        &mut self,
        _rpc: AppendEntriesRequest<MetaRaftConfig>,
        _option: RPCOption,
    ) -> Result<AppendResult<MetaRaftConfig>, RPCError<MetaRaftConfig>> {
        Err(RPCError::Unreachable(Unreachable::new(&AnyError::error(
            "standalone node",
        ))))
    }

    async fn vote(
        &mut self,
        _rpc: VoteRequest<MetaRaftConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<MetaRaftConfig>, RPCError<MetaRaftConfig>> {
        Err(RPCError::Unreachable(Unreachable::new(&AnyError::error(
            "standalone node",
        ))))
    }

    async fn full_snapshot(
        &mut self,
        _vote: VoteOf<MetaRaftConfig>,
        _snapshot: SnapshotOf<MetaRaftConfig, Self::SnapshotData>,
        _cancel: impl Future<Output = ReplicationClosed> + openraft::OptionalSend + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<MetaRaftConfig>, StreamingError<MetaRaftConfig>> {
        Err(StreamingError::Unreachable(Unreachable::new(
            &AnyError::error("standalone node"),
        )))
    }
}

pub async fn start_meta_group(
    data_dir: impl AsRef<Path>,
    fsync: FsyncMode,
    hash_length: usize,
) -> Result<MetaStore, Box<dyn std::error::Error>> {
    let path = data_dir.as_ref().join("group-0");
    std::fs::create_dir_all(&path)?;

    let syncs = Arc::new(AtomicU64::new(0));
    let proposals = Arc::new(AtomicU64::new(0));
    let log_store = LogStore::<MetaRaftConfig>::open(&path, fsync, Arc::clone(&syncs))?;

    let mirror = Arc::new(ArcSwap::from_pointee(Meta::new(hash_length)));
    let state_machine = MetaStateMachine::new(hash_length, Arc::clone(&mirror));

    let cfg = Arc::new(
        Config {
            heartbeat_interval: 500,
            election_timeout_min: 1500,
            election_timeout_max: 3000,
            enable_pre_vote: Some(true),
            ..Config::default()
        }
        .validate()?,
    );

    let raft = Raft::new(
        NODE_ID,
        cfg,
        StandaloneNetworkFactory,
        log_store,
        state_machine.clone(),
    )
    .await?;

    let mut nodes: BTreeMap<u64, NodeInfo> = BTreeMap::new();
    nodes.insert(NODE_ID, NodeInfo::default());
    let voters = std::collections::BTreeSet::from([NODE_ID]);
    match raft.initialize(Membership::new(vec![voters], nodes)?).await {
        Ok(()) => {}
        Err(RaftError::APIError(InitializeError::NotAllowed(_))) => {}
        Err(err) => return Err(err.into()),
    }

    raft.wait(Some(std::time::Duration::from_secs(5)))
        .current_leader(NODE_ID, "group-0")
        .await?;
    raft.wait_for_recovery(Some(std::time::Duration::from_secs(5)))
        .await?;

    Ok(MetaStore::from_parts(mirror, raft, proposals, syncs))
}
