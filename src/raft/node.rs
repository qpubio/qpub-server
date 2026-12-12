//! Single-node Group 0 Raft (R=1). The raft runtime owns its own thread so
//! heartbeats do not share the WebSocket current-thread runtime.

use std::collections::BTreeMap;
use std::future::Future;
use std::io::Cursor;
use std::path::{Path, PathBuf};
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
use tokio::sync::{mpsc, oneshot};

use crate::config::FsyncMode;

use super::log_store::LogStore;
use super::meta_machine::MetaStateMachine;
use super::meta_sm::{
    ApplyError, ApplyOutcome, Meta, MetaCommand, MetaResponse, MetaStore, RaftWrite,
};
use super::queue_machine::QueueStateMachine;
use super::queue_sm::{
    self, ApplyError as QueueApplyError, QueueCommand, QueueRaftResponse, QueueStore, QueueWrite,
};
use super::MetaRaft;
use super::MetaRaftConfig;
use super::QueueRaft;
use super::QueueRaftConfig;

const NODE_ID: u64 = 1;
const RAFT_OP_QUEUE: usize = 64;

pub struct StandaloneNetwork;

pub struct StandaloneNetworkFactory;

impl RaftNetworkFactory<MetaRaftConfig> for StandaloneNetworkFactory {
    type Network = StandaloneNetwork;

    async fn new_client(&mut self, _target: u64, _node: &NodeInfo) -> Self::Network {
        StandaloneNetwork
    }
}

macro_rules! standalone_unreachable {
    ($ty:ty) => {
        impl RaftNetworkV2<$ty> for StandaloneNetwork {
            type SnapshotData = Cursor<Vec<u8>>;

            async fn append_entries(
                &mut self,
                _rpc: AppendEntriesRequest<$ty>,
                _option: RPCOption,
            ) -> Result<AppendResult<$ty>, RPCError<$ty>> {
                Err(RPCError::Unreachable(Unreachable::new(&AnyError::error(
                    "standalone node",
                ))))
            }

            async fn vote(
                &mut self,
                _rpc: VoteRequest<$ty>,
                _option: RPCOption,
            ) -> Result<VoteResponse<$ty>, RPCError<$ty>> {
                Err(RPCError::Unreachable(Unreachable::new(&AnyError::error(
                    "standalone node",
                ))))
            }

            async fn full_snapshot(
                &mut self,
                _vote: VoteOf<$ty>,
                _snapshot: SnapshotOf<$ty, Self::SnapshotData>,
                _cancel: impl Future<Output = ReplicationClosed> + openraft::OptionalSend + 'static,
                _option: RPCOption,
            ) -> Result<SnapshotResponse<$ty>, StreamingError<$ty>> {
                Err(StreamingError::Unreachable(Unreachable::new(
                    &AnyError::error("standalone node"),
                )))
            }
        }
    };
}

standalone_unreachable!(MetaRaftConfig);
standalone_unreachable!(QueueRaftConfig);

pub async fn start_meta_group(
    data_dir: impl AsRef<Path>,
    fsync: FsyncMode,
    hash_length: usize,
) -> Result<MetaStore, Box<dyn std::error::Error>> {
    let path = data_dir.as_ref().join("group-0");
    std::fs::create_dir_all(&path)?;

    let syncs = Arc::new(AtomicU64::new(0));
    let proposals = Arc::new(AtomicU64::new(0));
    let mirror = Arc::new(ArcSwap::from_pointee(Meta::new(hash_length)));
    let (ready_tx, ready_rx) = oneshot::channel();
    let raft_path = path;
    std::thread::Builder::new()
        .name("raft-g0".into())
        .spawn(move || {
            if let Err(err) = run_raft_thread(
                raft_path,
                fsync,
                hash_length,
                mirror,
                proposals,
                syncs,
                ready_tx,
            ) {
                eprintln!("raft group-0 thread exited: {err}");
            }
        })?;

    ready_rx
        .await
        .map_err(|_| "raft group-0 thread stopped during startup".into())
}

fn run_raft_thread(
    path: PathBuf,
    fsync: FsyncMode,
    hash_length: usize,
    mirror: Arc<ArcSwap<Meta>>,
    proposals: Arc<AtomicU64>,
    syncs: Arc<AtomicU64>,
    ready: oneshot::Sender<MetaStore>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    rt.block_on(
        async move { run_raft(path, fsync, hash_length, mirror, proposals, syncs, ready).await },
    )
}

async fn run_raft(
    path: PathBuf,
    fsync: FsyncMode,
    hash_length: usize,
    mirror: Arc<ArcSwap<Meta>>,
    proposals: Arc<AtomicU64>,
    syncs: Arc<AtomicU64>,
    ready: oneshot::Sender<MetaStore>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let log_store = LogStore::<MetaRaftConfig>::open(&path, fsync, Arc::clone(&syncs))?;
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

    let (raft_tx, mut raft_rx) = mpsc::channel(RAFT_OP_QUEUE);
    let store = MetaStore::from_parts(mirror, raft_tx, proposals, syncs);

    ready
        .send(store)
        .map_err(|_| "meta raft ready channel closed")?;

    while let Some(write) = raft_rx.recv().await {
        let RaftWrite { cmd, reply } = write;
        let result = client_write(&raft, cmd).await;
        let _ = reply.send(result);
    }
    Ok(())
}

async fn client_write(raft: &MetaRaft, cmd: MetaCommand) -> Result<ApplyOutcome, ApplyError> {
    let response = raft
        .client_write(cmd)
        .await
        .map_err(|_| ApplyError::InvalidTenant)?
        .data
        .clone();
    match response {
        MetaResponse::Applied(outcome) => Ok(outcome),
        MetaResponse::Rejected(err) => Err(err),
    }
}

pub struct QueueStandaloneNetworkFactory;

impl RaftNetworkFactory<QueueRaftConfig> for QueueStandaloneNetworkFactory {
    type Network = StandaloneNetwork;

    async fn new_client(&mut self, _target: u64, _node: &NodeInfo) -> Self::Network {
        StandaloneNetwork
    }
}

pub async fn start_queue_group(
    data_dir: impl AsRef<Path>,
    fsync: FsyncMode,
) -> Result<QueueStore, Box<dyn std::error::Error>> {
    let path = data_dir.as_ref().join("group-1");
    std::fs::create_dir_all(&path)?;

    let syncs = Arc::new(AtomicU64::new(0));
    let proposals = Arc::new(AtomicU64::new(0));
    let (ready_tx, ready_rx) = oneshot::channel();
    let raft_path = path;
    std::thread::Builder::new()
        .name("raft-g1".into())
        .spawn(move || {
            if let Err(err) = run_queue_raft_thread(raft_path, fsync, proposals, syncs, ready_tx) {
                eprintln!("raft group-1 thread exited: {err}");
            }
        })?;

    ready_rx
        .await
        .map_err(|_| "raft group-1 thread stopped during startup".into())
}

fn run_queue_raft_thread(
    path: PathBuf,
    fsync: FsyncMode,
    proposals: Arc<AtomicU64>,
    syncs: Arc<AtomicU64>,
    ready: oneshot::Sender<QueueStore>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    rt.block_on(async move { run_queue_raft(path, fsync, proposals, syncs, ready).await })
}

async fn run_queue_raft(
    path: PathBuf,
    fsync: FsyncMode,
    proposals: Arc<AtomicU64>,
    syncs: Arc<AtomicU64>,
    ready: oneshot::Sender<QueueStore>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let log_store = LogStore::<QueueRaftConfig>::open(&path, fsync, Arc::clone(&syncs))?;
    let state_machine = QueueStateMachine::new();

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
        QueueStandaloneNetworkFactory,
        log_store,
        state_machine,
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
        .current_leader(NODE_ID, "group-1")
        .await?;
    raft.wait_for_recovery(Some(std::time::Duration::from_secs(5)))
        .await?;

    let (raft_tx, mut raft_rx) = mpsc::channel(RAFT_OP_QUEUE);
    let store = QueueStore::from_parts(raft_tx, proposals, syncs);

    ready
        .send(store)
        .map_err(|_| "queue raft ready channel closed")?;

    while let Some(write) = raft_rx.recv().await {
        let QueueWrite { cmd, reply } = write;
        let result = queue_client_write(&raft, cmd).await;
        let _ = reply.send(result);
    }
    Ok(())
}

async fn queue_client_write(
    raft: &QueueRaft,
    cmd: QueueCommand,
) -> Result<queue_sm::QueueResponse, QueueApplyError> {
    let response = raft
        .client_write(cmd)
        .await
        .map_err(|_| QueueApplyError::InvalidTransition)?
        .data
        .clone();
    match response {
        QueueRaftResponse::Applied(resp) => Ok(resp),
        QueueRaftResponse::Rejected(err) => Err(err),
    }
}
