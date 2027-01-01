//! Single-node Group 0 Raft (R=1). The raft runtime owns its own thread so
//! heartbeats do not share the WebSocket current-thread runtime.

use std::collections::BTreeMap;
use std::future::Future;
use std::io::Cursor;
use std::path::{Path, PathBuf};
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

use std::sync::atomic::AtomicU64;

use crate::config::FsyncMode;
use crate::mesh::raft_bridge::RpcToRaft;

use super::cluster::{
    drain_mesh_inbound, drain_queue_mesh_inbound, queue_sync_membership_loop,
    queue_watch_leader_loop, sync_membership_loop, watch_leader_loop, MeshRaftNetworkFactory,
    MetaClusterState, QueueMeshRaftNetworkFactory, QueueShardClusterState,
};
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

const STANDALONE_RAFT_ID: u64 = 1;
const RAFT_OP_QUEUE: usize = 64;

/// Cluster Group 0 wiring from `main` (mesh lanes + SWIM member set).
pub struct MetaClusterStart {
    pub cluster: MetaClusterState,
    pub mesh_inbound_rx: tokio::sync::mpsc::Receiver<RpcToRaft>,
    /// True when `CLUSTER_BOOTSTRAP` is set. Joiners leave this false.
    pub bootstrap_voter: bool,
}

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
    cluster_start: Option<MetaClusterStart>,
) -> Result<MetaStore, Box<dyn std::error::Error>> {
    let path = data_dir.as_ref().join("group-0");
    std::fs::create_dir_all(&path)?;

    let syncs = Arc::new(AtomicU64::new(0));
    let proposals = Arc::new(AtomicU64::new(0));
    let mirror = Arc::new(ArcSwap::from_pointee(Meta::new(hash_length)));
    let applied_index = cluster_start
        .as_ref()
        .map(|c| Arc::clone(&c.cluster.applied_index))
        .unwrap_or_else(|| Arc::new(AtomicU64::new(0)));
    let (ready_tx, ready_rx) = oneshot::channel();
    let raft_path = path;
    std::thread::Builder::new()
        .name("raft-g0".into())
        .spawn(move || {
            if let Err(err) = run_raft_thread(MetaRaftThreadArgs {
                path: raft_path,
                fsync,
                hash_length,
                mirror,
                proposals,
                syncs,
                applied_index,
                cluster_start,
                ready: ready_tx,
            }) {
                eprintln!("raft group-0 thread exited: {err}");
            }
        })?;

    ready_rx
        .await
        .map_err(|_| "raft group-0 thread stopped during startup".into())
}

struct MetaRaftThreadArgs {
    path: PathBuf,
    fsync: FsyncMode,
    hash_length: usize,
    mirror: Arc<ArcSwap<Meta>>,
    proposals: Arc<AtomicU64>,
    syncs: Arc<AtomicU64>,
    applied_index: Arc<AtomicU64>,
    cluster_start: Option<MetaClusterStart>,
    ready: oneshot::Sender<MetaStore>,
}

fn run_raft_thread(
    args: MetaRaftThreadArgs,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    rt.block_on(async move { run_raft(args).await })
}

async fn run_raft(
    args: MetaRaftThreadArgs,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let MetaRaftThreadArgs {
        path,
        fsync,
        hash_length,
        mirror,
        proposals,
        syncs,
        applied_index,
        cluster_start,
        ready,
    } = args;
    let log_store = LogStore::<MetaRaftConfig>::open(&path, fsync, Arc::clone(&syncs))?;
    let state_machine =
        MetaStateMachine::new(hash_length, Arc::clone(&mirror), Arc::clone(&applied_index));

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

    let raft_id = cluster_start
        .as_ref()
        .map(|c| c.cluster.raft_id)
        .unwrap_or(STANDALONE_RAFT_ID);

    let mut log_probe = log_store.clone();
    let stored = openraft::storage::RaftLogStorage::get_log_state(&mut log_probe)
        .await
        .map_err(|e| format!("group-0 log state: {e}"))?;
    let has_stored_state = stored.last_log_id.is_some();

    let raft = if let Some(ref start) = cluster_start {
        Raft::new(
            raft_id,
            cfg,
            MeshRaftNetworkFactory::new(start.cluster.clone()),
            log_store,
            state_machine.clone(),
        )
        .await?
    } else {
        Raft::new(
            raft_id,
            cfg,
            StandaloneNetworkFactory,
            log_store,
            state_machine.clone(),
        )
        .await?
    };

    let bootstrap = cluster_start
        .as_ref()
        .map(|c| c.bootstrap_voter)
        .unwrap_or(true);
    if (cluster_start.is_none() || bootstrap) && !has_stored_state {
        let mut nodes: BTreeMap<u64, NodeInfo> = BTreeMap::new();
        nodes.insert(raft_id, NodeInfo::default());
        let voters = std::collections::BTreeSet::from([raft_id]);
        match raft.initialize(Membership::new(vec![voters], nodes)?).await {
            Ok(()) => {}
            Err(RaftError::APIError(InitializeError::NotAllowed(_))) => {}
            Err(err) => return Err(err.into()),
        }
    }

    match &cluster_start {
        None => {
            raft.wait(Some(std::time::Duration::from_secs(5)))
                .current_leader(raft_id, "group-0")
                .await?;
            raft.wait_for_recovery(Some(std::time::Duration::from_secs(5)))
                .await?;
        }
        Some(start) if start.bootstrap_voter => {
            raft.wait(Some(std::time::Duration::from_secs(10)))
                .current_leader(raft_id, "group-0")
                .await?;
            let _ = raft
                .wait_for_recovery(Some(std::time::Duration::from_secs(10)))
                .await;
        }
        Some(_) => {
            // Joiners serve HTTP while catching up via mesh Raft RPC.
        }
    }

    let (raft_tx, mut raft_rx) = mpsc::channel(RAFT_OP_QUEUE);
    let cluster_cell = cluster_start.as_ref().map(|s| s.cluster.clone());
    let store = MetaStore::from_parts(
        mirror,
        raft_tx,
        proposals,
        syncs,
        applied_index,
        cluster_cell,
    );

    ready
        .send(store)
        .map_err(|_| "meta raft ready channel closed")?;

    if let Some(start) = cluster_start {
        let cluster = start.cluster.clone();
        let raft_lead = raft.clone();
        tokio::spawn(watch_leader_loop(raft_lead, cluster.clone()));
        let raft_bg = raft.clone();
        tokio::spawn(sync_membership_loop(raft_bg, cluster.clone()));
        let raft_in = raft.clone();
        tokio::spawn(drain_mesh_inbound(raft_in, start.mesh_inbound_rx, cluster));
    }

    while let Some(write) = raft_rx.recv().await {
        let RaftWrite { cmd, reply } = write;
        let result = client_write(&raft, cmd).await;
        let _ = reply.send(result);
    }
    Ok(())
}

pub(crate) async fn client_write(
    raft: &MetaRaft,
    cmd: MetaCommand,
) -> Result<ApplyOutcome, ApplyError> {
    let response = raft
        .client_write(cmd)
        .await
        .map_err(|_| ApplyError::Unavailable)?;
    match response.data {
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
        STANDALONE_RAFT_ID,
        cfg,
        QueueStandaloneNetworkFactory,
        log_store,
        state_machine,
    )
    .await?;

    let mut nodes: BTreeMap<u64, NodeInfo> = BTreeMap::new();
    nodes.insert(STANDALONE_RAFT_ID, NodeInfo::default());
    let voters = std::collections::BTreeSet::from([STANDALONE_RAFT_ID]);
    match raft.initialize(Membership::new(vec![voters], nodes)?).await {
        Ok(()) => {}
        Err(RaftError::APIError(InitializeError::NotAllowed(_))) => {}
        Err(err) => return Err(err.into()),
    }

    raft.wait(Some(std::time::Duration::from_secs(5)))
        .current_leader(STANDALONE_RAFT_ID, "group-1")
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

pub struct QueueShardStart {
    pub cluster: QueueShardClusterState,
    pub mesh_inbound_rx: mpsc::Receiver<RpcToRaft>,
    pub bootstrap_voter: bool,
}

pub async fn start_queue_shard(
    data_dir: impl AsRef<Path>,
    fsync: FsyncMode,
    start: QueueShardStart,
) -> Result<QueueStore, Box<dyn std::error::Error>> {
    let group_id = start.cluster.group_id;
    let path = data_dir.as_ref().join(format!("group-{group_id}"));
    std::fs::create_dir_all(&path)?;

    let syncs = Arc::new(AtomicU64::new(0));
    let proposals = Arc::new(AtomicU64::new(0));
    let (ready_tx, ready_rx) = oneshot::channel();
    std::thread::Builder::new()
        .name(format!("raft-g{group_id}"))
        .spawn(move || {
            if let Err(err) = run_queue_shard_thread(path, fsync, proposals, syncs, start, ready_tx)
            {
                eprintln!("raft group-{group_id} thread exited: {err}");
            }
        })?;

    ready_rx
        .await
        .map_err(|_| format!("raft group-{group_id} thread stopped during startup").into())
}

fn run_queue_shard_thread(
    path: PathBuf,
    fsync: FsyncMode,
    proposals: Arc<AtomicU64>,
    syncs: Arc<AtomicU64>,
    start: QueueShardStart,
    ready: oneshot::Sender<QueueStore>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    rt.block_on(
        async move { run_queue_shard_raft(path, fsync, proposals, syncs, start, ready).await },
    )
}

async fn run_queue_shard_raft(
    path: PathBuf,
    fsync: FsyncMode,
    proposals: Arc<AtomicU64>,
    syncs: Arc<AtomicU64>,
    start: QueueShardStart,
    ready: oneshot::Sender<QueueStore>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let QueueShardStart {
        cluster,
        mesh_inbound_rx,
        bootstrap_voter,
    } = start;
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
    let raft_id = cluster.raft_id;
    let group_id = cluster.group_id;

    let mut log_probe = log_store.clone();
    let stored = openraft::storage::RaftLogStorage::get_log_state(&mut log_probe)
        .await
        .map_err(|e| format!("group-{group_id} log state: {e}"))?;
    let has_stored_state = stored.last_log_id.is_some();

    let raft = Raft::new(
        raft_id,
        cfg,
        QueueMeshRaftNetworkFactory::new(cluster.clone()),
        log_store,
        state_machine,
    )
    .await?;

    if bootstrap_voter && !has_stored_state {
        let mut nodes: BTreeMap<u64, NodeInfo> = BTreeMap::new();
        nodes.insert(raft_id, NodeInfo::default());
        let voters = std::collections::BTreeSet::from([raft_id]);
        match raft.initialize(Membership::new(vec![voters], nodes)?).await {
            Ok(()) => {}
            Err(RaftError::APIError(InitializeError::NotAllowed(_))) => {}
            Err(err) => return Err(err.into()),
        }
    }

    let (raft_tx, mut raft_rx) = mpsc::channel(RAFT_OP_QUEUE);
    let store = QueueStore::from_parts(raft_tx, proposals, syncs);
    ready
        .send(store)
        .map_err(|_| "queue shard ready channel closed")?;

    tokio::spawn(queue_watch_leader_loop(raft.clone(), cluster.clone()));
    tokio::spawn(queue_sync_membership_loop(raft.clone(), cluster.clone()));
    tokio::spawn(drain_queue_mesh_inbound(
        raft.clone(),
        group_id,
        mesh_inbound_rx,
    ));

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
        .map_err(|_| QueueApplyError::Unavailable)?
        .data
        .clone();
    match response {
        QueueRaftResponse::Applied(resp) => Ok(resp),
        QueueRaftResponse::Rejected(err) => Err(err),
    }
}
