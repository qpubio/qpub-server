//! Group 0 cluster mode: mesh-backed `RaftNetworkV2` and membership.

use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::io::Cursor;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use openraft::errors::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::impls::ChangeMembers;
use openraft::network::v2::RaftNetworkV2;
use openraft::network::{RPCOption, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::rt::WatchReceiver;
use openraft::type_config::alias::{SnapshotOf, VoteOf};
use openraft::AnyError;
use openraft::NodeInfo;
use tokio::sync::{mpsc, oneshot};

use crate::mesh::raft_bridge::RaftRpcPending;
use crate::mesh::raft_bridge::{RaftMeshLanes, RpcToMesh, RpcToRaft};
use crate::mesh::types::{LiveMemberSet, MemberState};

use super::meta_sm::{ApplyError, ApplyOutcome, MetaCommand};
use super::rpc::{
    raft_node_id, OpRaftRpcEnvelope, RaftMeshCall, RaftRpcBody, StreamSnapshotError,
    StreamVoteError,
};
use super::MetaRaft;
use super::MetaRaftConfig;

pub const META_VOTER_CAP: usize = 3;
const FORWARD_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone)]
pub struct MetaClusterState {
    pub node_id: String,
    pub raft_id: u64,
    pub lanes: RaftMeshLanes,
    pub pending: Arc<RaftRpcPending>,
    pub id_by_raft: Arc<std::sync::Mutex<HashMap<u64, String>>>,
    pub applied_index: Arc<AtomicU64>,
    pub current_leader: Arc<AtomicU64>,
    pub members: Arc<ArcSwap<LiveMemberSet>>,
}

impl MetaClusterState {
    pub fn new(
        node_id: String,
        lanes: RaftMeshLanes,
        pending: Arc<RaftRpcPending>,
        members: Arc<ArcSwap<LiveMemberSet>>,
        applied_index: Arc<AtomicU64>,
        current_leader: Arc<AtomicU64>,
    ) -> Self {
        let raft_id = raft_node_id(&node_id);
        let mut id_by_raft = HashMap::new();
        id_by_raft.insert(raft_id, node_id.clone());
        Self {
            node_id,
            raft_id,
            lanes,
            pending,
            id_by_raft: Arc::new(std::sync::Mutex::new(id_by_raft)),
            applied_index,
            current_leader,
            members,
        }
    }

    pub fn refresh_node_maps(&self, members: &LiveMemberSet) {
        let mut id_by_raft = self.id_by_raft.lock().expect("id_by_raft");
        for m in &members.members {
            let rid = raft_node_id(&m.node_id);
            match id_by_raft.get(&rid) {
                Some(existing) if existing != &m.node_id => {
                    eprintln!(
                        "raft node id collision: {} and {} both hash to {rid}",
                        existing, m.node_id
                    );
                }
                _ => {
                    id_by_raft.insert(rid, m.node_id.clone());
                }
            }
        }
    }

    pub fn peer_for_raft(&self, target: u64) -> Option<String> {
        let members = self.members.load_full();
        self.refresh_node_maps(&members);
        self.id_by_raft.lock().ok()?.get(&target).cloned()
    }
}

pub struct MeshRaftNetworkFactory {
    state: MetaClusterState,
}

impl MeshRaftNetworkFactory {
    pub fn new(state: MetaClusterState) -> Self {
        Self { state }
    }
}

impl RaftNetworkFactory<MetaRaftConfig> for MeshRaftNetworkFactory {
    type Network = MeshRaftNetwork;

    async fn new_client(&mut self, target: u64, _node: &NodeInfo) -> Self::Network {
        MeshRaftNetwork {
            target,
            state: self.state.clone(),
        }
    }
}

pub struct MeshRaftNetwork {
    target: u64,
    state: MetaClusterState,
}

impl MeshRaftNetwork {
    async fn round_trip(
        &mut self,
        body: RaftMeshCall,
        timeout: Duration,
    ) -> Result<RaftMeshCall, RPCError<MetaRaftConfig>> {
        let peer = self.state.peer_for_raft(self.target).ok_or_else(|| {
            RPCError::Unreachable(Unreachable::new(&AnyError::error("unknown raft peer")))
        })?;
        let correlation_id = self.state.pending.next_correlation();
        let envelope = OpRaftRpcEnvelope::meta_request(&self.state.node_id, correlation_id, body);
        let (reply_tx, reply_rx) = oneshot::channel();
        self.state.pending.register(correlation_id, reply_tx);
        if self
            .state
            .lanes
            .to_mesh
            .send(RpcToMesh::Send { peer, envelope })
            .await
            .is_err()
        {
            self.state.pending.forget(correlation_id);
            return Err(RPCError::Unreachable(Unreachable::new(&AnyError::error(
                "mesh down",
            ))));
        }
        match tokio::time::timeout(timeout, reply_rx).await {
            Ok(Ok(Ok(env))) => match env.body {
                RaftRpcBody::Meta(call) => Ok(call),
                RaftRpcBody::Queue(_) => Err(RPCError::Unreachable(Unreachable::new(
                    &AnyError::error("queue reply on meta rpc"),
                ))),
            },
            Ok(Ok(Err(()))) => {
                self.state.pending.forget(correlation_id);
                Err(RPCError::Unreachable(Unreachable::new(&AnyError::error(
                    "rpc failed",
                ))))
            }
            Ok(Err(_)) => {
                self.state.pending.forget(correlation_id);
                Err(RPCError::Unreachable(Unreachable::new(&AnyError::error(
                    "mesh dropped",
                ))))
            }
            Err(_) => {
                self.state.pending.forget(correlation_id);
                Err(RPCError::Timeout(openraft::errors::Timeout {
                    action: openraft::network::RPCTypes::AppendEntries,
                    id: self.state.raft_id,
                    target: self.target,
                    timeout,
                }))
            }
        }
    }
}

impl RaftNetworkV2<MetaRaftConfig> for MeshRaftNetwork {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<MetaRaftConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<MetaRaftConfig>, RPCError<MetaRaftConfig>> {
        let reply = self
            .round_trip(RaftMeshCall::AppendEntries(rpc), option.soft_ttl())
            .await?;
        match reply {
            RaftMeshCall::AppendEntriesReply(result) => Ok(result.map_err(Into::into)),
            RaftMeshCall::AppendEntriesFatal(err) => Err(RPCError::Unreachable(Unreachable::new(
                &AnyError::error(err),
            ))),
            _ => Err(RPCError::Unreachable(Unreachable::new(&AnyError::error(
                "unexpected append reply",
            )))),
        }
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<MetaRaftConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<MetaRaftConfig>, RPCError<MetaRaftConfig>> {
        let reply = self
            .round_trip(RaftMeshCall::Vote(rpc), option.soft_ttl())
            .await?;
        match reply {
            RaftMeshCall::VoteReply(Ok(resp)) => Ok(resp),
            RaftMeshCall::VoteReply(Err(err)) => Err(RPCError::Unreachable(Unreachable::new(
                &AnyError::error(format!("{err:?}")),
            ))),
            _ => Err(RPCError::Unreachable(Unreachable::new(&AnyError::error(
                "unexpected vote reply",
            )))),
        }
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<MetaRaftConfig>,
        snapshot: SnapshotOf<MetaRaftConfig, Self::SnapshotData>,
        cancel: impl Future<Output = ReplicationClosed> + openraft::OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<MetaRaftConfig>, StreamingError<MetaRaftConfig>> {
        let data = snapshot.snapshot.into_inner();
        let timeout = option.soft_ttl();
        tokio::select! {
            _ = cancel => Err(StreamingError::Unreachable(Unreachable::new(
                &AnyError::error("snapshot cancelled"),
            ))),
            reply = self.round_trip(
                RaftMeshCall::InstallSnapshot {
                    vote,
                    meta: snapshot.meta,
                    data,
                },
                timeout,
            ) => {
                let reply = reply.map_err(|e| {
                    StreamingError::Unreachable(Unreachable::new(&AnyError::error(format!("{e:?}"))))
                })?;
                match reply {
                    RaftMeshCall::InstallSnapshotReply(Ok(())) => Ok(SnapshotResponse::new(vote)),
                    _ => Err(StreamingError::Unreachable(Unreachable::new(
                        &AnyError::error("snapshot install failed"),
                    ))),
                }
            }
        }
    }
}

pub async fn handle_inbound_rpc(
    raft: &MetaRaft,
    from_peer: &str,
    envelope: OpRaftRpcEnvelope,
) -> OpRaftRpcEnvelope {
    let id = envelope.correlation_id;
    let from = from_peer.to_string();
    let RaftRpcBody::Meta(call) = envelope.body else {
        return OpRaftRpcEnvelope::meta_response(
            &from,
            id,
            RaftMeshCall::ForwardMetaReply(Err(ApplyError::Unavailable)),
        );
    };
    let body = match call {
        RaftMeshCall::AppendEntries(rpc) => match raft.append_entries(rpc).await {
            Ok(result) => RaftMeshCall::AppendEntriesReply(result.map_err(Into::into)),
            Err(err) => RaftMeshCall::AppendEntriesFatal(format!("{err:?}")),
        },
        RaftMeshCall::Vote(rpc) => {
            let result = raft.vote(rpc).await;
            RaftMeshCall::VoteReply(result.map_err(|e| StreamVoteError::Other(format!("{e:?}"))))
        }
        RaftMeshCall::InstallSnapshot { vote, meta, data } => {
            let snap = SnapshotOf::<MetaRaftConfig, Cursor<Vec<u8>>> {
                meta,
                snapshot: Cursor::new(data),
            };
            let result = raft.install_full_snapshot(vote, snap).await;
            RaftMeshCall::InstallSnapshotReply(
                result
                    .map(|_| ())
                    .map_err(|e| StreamSnapshotError::Other(format!("{e:?}"))),
            )
        }
        RaftMeshCall::ForwardMeta { cmd } => match super::node::client_write(raft, cmd).await {
            Ok(outcome) => RaftMeshCall::ForwardMetaReply(Ok(outcome)),
            Err(err) => RaftMeshCall::ForwardMetaReply(Err(err)),
        },
        _ => RaftMeshCall::ForwardMetaReply(Err(ApplyError::Unavailable)),
    };
    OpRaftRpcEnvelope::meta_response(&from, id, body)
}

pub async fn forward_meta_to_leader(
    state: &MetaClusterState,
    leader_raft_id: u64,
    cmd: MetaCommand,
) -> Result<ApplyOutcome, ApplyError> {
    let peer = state
        .peer_for_raft(leader_raft_id)
        .ok_or(ApplyError::Unavailable)?;
    let correlation_id = state.pending.next_correlation();
    let envelope = OpRaftRpcEnvelope::meta_request(
        &state.node_id,
        correlation_id,
        RaftMeshCall::ForwardMeta { cmd },
    );
    let (reply_tx, reply_rx) = oneshot::channel();
    state.pending.register(correlation_id, reply_tx);
    if state
        .lanes
        .to_mesh
        .send(RpcToMesh::Send { peer, envelope })
        .await
        .is_err()
    {
        state.pending.forget(correlation_id);
        return Err(ApplyError::Unavailable);
    }
    match tokio::time::timeout(FORWARD_TIMEOUT, reply_rx).await {
        Ok(Ok(Ok(env))) => match env.body {
            RaftRpcBody::Meta(RaftMeshCall::ForwardMetaReply(result)) => result,
            _ => Err(ApplyError::Unavailable),
        },
        _ => {
            state.pending.forget(correlation_id);
            Err(ApplyError::Unavailable)
        }
    }
}

/// Next add-only membership step. Never removes a voter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MembershipStep {
    AddLearner(u64),
    PromoteVoter(u64),
}

pub fn next_membership_step(
    voters: &BTreeSet<u64>,
    learners: &BTreeSet<u64>,
    alive_raft_ids: &[u64],
    voter_cap: usize,
) -> Option<MembershipStep> {
    for id in alive_raft_ids {
        if !voters.contains(id) && !learners.contains(id) {
            return Some(MembershipStep::AddLearner(*id));
        }
    }
    if voters.len() < voter_cap {
        for id in alive_raft_ids {
            if learners.contains(id) && !voters.contains(id) {
                return Some(MembershipStep::PromoteVoter(*id));
            }
        }
    }
    None
}

fn store_leader(state: &MetaClusterState, leader: Option<u64>) {
    match leader {
        Some(id) => state.current_leader.store(id, Ordering::Relaxed),
        None => state.current_leader.store(0, Ordering::Relaxed),
    }
}

pub async fn watch_leader_loop(raft: MetaRaft, state: MetaClusterState) {
    let mut metrics_rx = raft.metrics();
    loop {
        store_leader(&state, metrics_rx.borrow_watched().current_leader);
        if metrics_rx.changed().await.is_err() {
            break;
        }
    }
}

pub async fn sync_membership_loop(raft: MetaRaft, state: MetaClusterState) {
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    loop {
        interval.tick().await;
        let members = state.members.load_full();
        state.refresh_node_maps(&members);
        let metrics = raft.metrics().borrow_watched().clone();
        store_leader(&state, metrics.current_leader);
        if metrics.current_leader != Some(state.raft_id) {
            continue;
        }
        let membership = metrics.membership_config.membership();
        let voters: BTreeSet<u64> = membership.voter_ids().collect();
        let learners: BTreeSet<u64> = membership.non_write_voter_ids().collect();
        let mut alive: Vec<u64> = members
            .members
            .iter()
            .filter(|m| m.state == MemberState::Alive)
            .map(|m| raft_node_id(&m.node_id))
            .collect();
        alive.sort_unstable();
        alive.dedup();
        match next_membership_step(&voters, &learners, &alive, META_VOTER_CAP) {
            Some(MembershipStep::AddLearner(id)) => {
                let _ = raft.add_learner(id, NodeInfo::default(), true).await;
            }
            Some(MembershipStep::PromoteVoter(id)) => {
                let _ = raft
                    .change_membership(ChangeMembers::AddVoterIds(BTreeSet::from([id])), false)
                    .await;
            }
            None => {}
        }
    }
}

pub async fn drain_mesh_inbound(
    raft: MetaRaft,
    mut rx: mpsc::Receiver<RpcToRaft>,
    _cluster: MetaClusterState,
) {
    while let Some(msg) = rx.recv().await {
        let raft = raft.clone();
        tokio::spawn(async move {
            let reply_body = handle_inbound_rpc(&raft, &msg.from_peer, msg.envelope).await;
            let _ = msg.reply.send(reply_body);
        });
    }
}

use super::rpc::QueueRaftCall;
use super::QueueRaft;
use super::QueueRaftConfig;

#[derive(Clone)]
pub struct QueueShardClusterState {
    pub node_id: String,
    pub raft_id: u64,
    pub group_id: u64,
    pub shard: usize,
    pub raft_replicas: usize,
    pub lanes: RaftMeshLanes,
    pub pending: Arc<RaftRpcPending>,
    pub id_by_raft: Arc<std::sync::Mutex<HashMap<u64, String>>>,
    pub members: Arc<ArcSwap<LiveMemberSet>>,
    pub current_leader: Arc<AtomicU64>,
    pub voters: Arc<AtomicUsize>,
}

impl QueueShardClusterState {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        node_id: String,
        shard: usize,
        group_id: u64,
        raft_replicas: usize,
        lanes: RaftMeshLanes,
        pending: Arc<RaftRpcPending>,
        members: Arc<ArcSwap<LiveMemberSet>>,
        current_leader: Arc<AtomicU64>,
    ) -> Self {
        let raft_id = raft_node_id(&node_id);
        let mut id_by_raft = HashMap::new();
        id_by_raft.insert(raft_id, node_id.clone());
        Self {
            node_id,
            raft_id,
            group_id,
            shard,
            raft_replicas,
            lanes,
            pending,
            id_by_raft: Arc::new(std::sync::Mutex::new(id_by_raft)),
            members,
            current_leader,
            voters: Arc::new(AtomicUsize::new(0)),
        }
    }

    pub fn leader_raft_id(&self) -> Option<u64> {
        match self.current_leader.load(Ordering::Relaxed) {
            0 => None,
            id => Some(id),
        }
    }

    pub fn voter_count(&self) -> usize {
        self.voters.load(Ordering::Relaxed)
    }

    pub fn refresh_node_maps(&self, members: &LiveMemberSet) {
        let mut id_by_raft = self.id_by_raft.lock().expect("id_by_raft");
        for m in &members.members {
            id_by_raft
                .entry(raft_node_id(&m.node_id))
                .or_insert_with(|| m.node_id.clone());
        }
    }

    pub fn peer_for_raft(&self, target: u64) -> Option<String> {
        let members = self.members.load_full();
        self.refresh_node_maps(&members);
        self.id_by_raft.lock().ok()?.get(&target).cloned()
    }

    pub fn leader_node(&self) -> Option<String> {
        let leader = self.current_leader.load(Ordering::Relaxed);
        if leader == 0 {
            None
        } else {
            self.peer_for_raft(leader)
        }
    }

    pub fn node_is_reachable(&self, node_id: &str) -> bool {
        let members = self.members.load_full();
        members.members.iter().any(|m| {
            m.node_id == node_id && matches!(m.state, MemberState::Alive | MemberState::Suspect)
        })
    }

    pub fn is_leader(&self) -> bool {
        self.current_leader.load(Ordering::Relaxed) == self.raft_id
    }
}

pub struct QueueMeshRaftNetworkFactory {
    state: QueueShardClusterState,
}

impl QueueMeshRaftNetworkFactory {
    pub fn new(state: QueueShardClusterState) -> Self {
        Self { state }
    }
}

impl RaftNetworkFactory<QueueRaftConfig> for QueueMeshRaftNetworkFactory {
    type Network = QueueMeshRaftNetwork;

    async fn new_client(&mut self, target: u64, _node: &NodeInfo) -> Self::Network {
        QueueMeshRaftNetwork {
            target,
            state: self.state.clone(),
        }
    }
}

pub struct QueueMeshRaftNetwork {
    target: u64,
    state: QueueShardClusterState,
}

impl QueueMeshRaftNetwork {
    async fn round_trip(
        &mut self,
        body: QueueRaftCall,
        timeout: Duration,
    ) -> Result<QueueRaftCall, RPCError<QueueRaftConfig>> {
        let peer = self.state.peer_for_raft(self.target).ok_or_else(|| {
            RPCError::Unreachable(Unreachable::new(&AnyError::error("unknown raft peer")))
        })?;
        let correlation_id = self.state.pending.next_correlation();
        let envelope = OpRaftRpcEnvelope::queue_request(
            &self.state.node_id,
            correlation_id,
            self.state.group_id,
            body,
        );
        let (reply_tx, reply_rx) = oneshot::channel();
        self.state.pending.register(correlation_id, reply_tx);
        if self
            .state
            .lanes
            .to_mesh
            .send(RpcToMesh::Send { peer, envelope })
            .await
            .is_err()
        {
            self.state.pending.forget(correlation_id);
            return Err(RPCError::Unreachable(Unreachable::new(&AnyError::error(
                "mesh down",
            ))));
        }
        match tokio::time::timeout(timeout, reply_rx).await {
            Ok(Ok(Ok(env))) => match env.body {
                RaftRpcBody::Queue(call) => Ok(call),
                RaftRpcBody::Meta(_) => Err(RPCError::Unreachable(Unreachable::new(
                    &AnyError::error("meta reply on queue rpc"),
                ))),
            },
            Ok(Ok(Err(()))) => {
                self.state.pending.forget(correlation_id);
                Err(RPCError::Unreachable(Unreachable::new(&AnyError::error(
                    "rpc failed",
                ))))
            }
            Ok(Err(_)) => {
                self.state.pending.forget(correlation_id);
                Err(RPCError::Unreachable(Unreachable::new(&AnyError::error(
                    "mesh dropped",
                ))))
            }
            Err(_) => {
                self.state.pending.forget(correlation_id);
                Err(RPCError::Timeout(openraft::errors::Timeout {
                    action: openraft::network::RPCTypes::AppendEntries,
                    id: self.state.raft_id,
                    target: self.target,
                    timeout,
                }))
            }
        }
    }
}

impl RaftNetworkV2<QueueRaftConfig> for QueueMeshRaftNetwork {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<QueueRaftConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<QueueRaftConfig>, RPCError<QueueRaftConfig>> {
        let reply = self
            .round_trip(QueueRaftCall::AppendEntries(rpc), option.soft_ttl())
            .await?;
        match reply {
            QueueRaftCall::AppendEntriesReply(result) => Ok(result.map_err(Into::into)),
            QueueRaftCall::AppendEntriesFatal(err) => Err(RPCError::Unreachable(Unreachable::new(
                &AnyError::error(err),
            ))),
            _ => Err(RPCError::Unreachable(Unreachable::new(&AnyError::error(
                "unexpected append reply",
            )))),
        }
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<QueueRaftConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<QueueRaftConfig>, RPCError<QueueRaftConfig>> {
        let reply = self
            .round_trip(QueueRaftCall::Vote(rpc), option.soft_ttl())
            .await?;
        match reply {
            QueueRaftCall::VoteReply(Ok(resp)) => Ok(resp),
            QueueRaftCall::VoteReply(Err(err)) => Err(RPCError::Unreachable(Unreachable::new(
                &AnyError::error(format!("{err:?}")),
            ))),
            _ => Err(RPCError::Unreachable(Unreachable::new(&AnyError::error(
                "unexpected vote reply",
            )))),
        }
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<QueueRaftConfig>,
        snapshot: SnapshotOf<QueueRaftConfig, Self::SnapshotData>,
        cancel: impl Future<Output = ReplicationClosed> + openraft::OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<QueueRaftConfig>, StreamingError<QueueRaftConfig>> {
        let data = snapshot.snapshot.into_inner();
        let timeout = option.soft_ttl();
        tokio::select! {
            _ = cancel => Err(StreamingError::Unreachable(Unreachable::new(
                &AnyError::error("snapshot cancelled"),
            ))),
            reply = self.round_trip(
                QueueRaftCall::InstallSnapshot {
                    vote,
                    meta: snapshot.meta,
                    data,
                },
                timeout,
            ) => {
                let reply = reply.map_err(|e| {
                    StreamingError::Unreachable(Unreachable::new(&AnyError::error(format!("{e:?}"))))
                })?;
                match reply {
                    QueueRaftCall::InstallSnapshotReply(Ok(())) => Ok(SnapshotResponse::new(vote)),
                    _ => Err(StreamingError::Unreachable(Unreachable::new(
                        &AnyError::error("snapshot install failed"),
                    ))),
                }
            }
        }
    }

    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<QueueRaftConfig>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<QueueRaftConfig>, RPCError<QueueRaftConfig>> {
        let reply = self
            .round_trip(QueueRaftCall::TransferLeader(req), option.soft_ttl())
            .await?;
        match reply {
            QueueRaftCall::TransferLeaderReply(resp) => Ok(resp),
            _ => Err(RPCError::Unreachable(Unreachable::new(&AnyError::error(
                "unexpected transfer reply",
            )))),
        }
    }
}

pub async fn handle_inbound_queue_rpc(
    raft: &QueueRaft,
    group_id: u64,
    from_peer: &str,
    envelope: OpRaftRpcEnvelope,
) -> OpRaftRpcEnvelope {
    let id = envelope.correlation_id;
    let from = from_peer.to_string();
    let RaftRpcBody::Queue(call) = envelope.body else {
        return OpRaftRpcEnvelope::queue_response(
            &from,
            id,
            group_id,
            QueueRaftCall::InstallSnapshotReply(Err(StreamSnapshotError::Other(
                "meta call on queue rpc".into(),
            ))),
        );
    };
    let body = match call {
        QueueRaftCall::AppendEntries(rpc) => match raft.append_entries(rpc).await {
            Ok(result) => QueueRaftCall::AppendEntriesReply(result.map_err(Into::into)),
            Err(err) => QueueRaftCall::AppendEntriesFatal(format!("{err:?}")),
        },
        QueueRaftCall::Vote(rpc) => {
            let result = raft.vote(rpc).await;
            QueueRaftCall::VoteReply(result.map_err(|e| StreamVoteError::Other(format!("{e:?}"))))
        }
        QueueRaftCall::InstallSnapshot { vote, meta, data } => {
            let snap = SnapshotOf::<QueueRaftConfig, Cursor<Vec<u8>>> {
                meta,
                snapshot: Cursor::new(data),
            };
            let result = raft.install_full_snapshot(vote, snap).await;
            QueueRaftCall::InstallSnapshotReply(
                result
                    .map(|_| ())
                    .map_err(|e| StreamSnapshotError::Other(format!("{e:?}"))),
            )
        }
        QueueRaftCall::TransferLeader(req) => {
            let result = raft.handle_transfer_leader(req).await;
            QueueRaftCall::TransferLeaderReply(result.unwrap_or(Err(
                openraft::raft::TransferLeaderError::LogNotFlushed {
                    expected: None,
                    actual: None,
                },
            )))
        }
        _ => QueueRaftCall::InstallSnapshotReply(Err(StreamSnapshotError::Other(
            "unexpected queue reply as request".into(),
        ))),
    };
    OpRaftRpcEnvelope::queue_response(&from, id, group_id, body)
}

fn store_queue_leader(state: &QueueShardClusterState, leader: Option<u64>) {
    state
        .current_leader
        .store(leader.unwrap_or(0), Ordering::Relaxed);
}

pub async fn queue_watch_leader_loop(raft: QueueRaft, state: QueueShardClusterState) {
    let mut metrics_rx = raft.metrics();
    loop {
        {
            let m = metrics_rx.borrow_watched();
            store_queue_leader(&state, m.current_leader);
            let voters = m.membership_config.membership().voter_ids().count();
            state.voters.store(voters, Ordering::Relaxed);
        }
        if metrics_rx.changed().await.is_err() {
            break;
        }
    }
}

fn queue_voter_cap(raft_replicas: usize, alive_nodes: usize) -> usize {
    raft_replicas.min(META_VOTER_CAP).min(alive_nodes).max(1)
}

fn preferred_leader_node(shard: usize, nodes_sorted: &[String]) -> Option<String> {
    if nodes_sorted.is_empty() {
        None
    } else {
        Some(nodes_sorted[shard % nodes_sorted.len()].clone())
    }
}

fn placement_nodes(voters: &BTreeSet<u64>, id_by_raft: &HashMap<u64, String>) -> Vec<String> {
    let mut nodes: Vec<String> = voters
        .iter()
        .filter_map(|id| id_by_raft.get(id).cloned())
        .collect();
    nodes.sort();
    nodes.dedup();
    nodes
}

fn node_is_alive(members: &LiveMemberSet, node_id: &str) -> bool {
    members
        .members
        .iter()
        .any(|m| m.node_id == node_id && m.state == MemberState::Alive)
}

pub async fn queue_sync_membership_loop(raft: QueueRaft, state: QueueShardClusterState) {
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    let mut transfer_backoff = Duration::from_secs(1);
    let mut next_transfer = tokio::time::Instant::now();
    loop {
        interval.tick().await;
        let members = state.members.load_full();
        state.refresh_node_maps(&members);
        let metrics = raft.metrics().borrow_watched().clone();
        store_queue_leader(&state, metrics.current_leader);
        if metrics.current_leader != Some(state.raft_id) {
            transfer_backoff = Duration::from_secs(1);
            continue;
        }
        let membership = metrics.membership_config.membership();
        let voters: BTreeSet<u64> = membership.voter_ids().collect();
        let learners: BTreeSet<u64> = membership.non_write_voter_ids().collect();
        let mut alive_nodes: Vec<String> = members
            .members
            .iter()
            .filter(|m| m.state == MemberState::Alive)
            .map(|m| m.node_id.clone())
            .collect();
        alive_nodes.sort();
        alive_nodes.dedup();
        let mut alive: Vec<u64> = alive_nodes.iter().map(|n| raft_node_id(n)).collect();
        alive.sort_unstable();
        alive.dedup();
        let cap = queue_voter_cap(state.raft_replicas, alive_nodes.len());
        match next_membership_step(&voters, &learners, &alive, cap) {
            Some(MembershipStep::AddLearner(id)) => {
                let _ = raft.add_learner(id, NodeInfo::default(), true).await;
                continue;
            }
            Some(MembershipStep::PromoteVoter(id)) => {
                let _ = raft
                    .change_membership(ChangeMembers::AddVoterIds(BTreeSet::from([id])), false)
                    .await;
                continue;
            }
            None => {}
        }
        let id_by_raft = state.id_by_raft.lock().expect("id_by_raft").clone();
        let placed = placement_nodes(&voters, &id_by_raft);
        if let Some(pref) = preferred_leader_node(state.shard, &placed) {
            let pref_raft = raft_node_id(&pref);
            if pref_raft != state.raft_id
                && voters.contains(&pref_raft)
                && node_is_alive(&members, &pref)
                && tokio::time::Instant::now() >= next_transfer
            {
                let _ = raft.trigger().transfer_leader(pref_raft).await;
                next_transfer = tokio::time::Instant::now() + transfer_backoff;
                transfer_backoff = (transfer_backoff * 2).min(Duration::from_secs(16));
            }
        }
    }
}

pub async fn drain_queue_mesh_inbound(
    raft: QueueRaft,
    group_id: u64,
    mut rx: mpsc::Receiver<RpcToRaft>,
) {
    while let Some(msg) = rx.recv().await {
        let raft = raft.clone();
        tokio::spawn(async move {
            let reply_body =
                handle_inbound_queue_rpc(&raft, group_id, &msg.from_peer, msg.envelope).await;
            let _ = msg.reply.send(reply_body);
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queue_voter_cap_is_min_replicas_three_nodes() {
        assert_eq!(queue_voter_cap(3, 1), 1);
        assert_eq!(queue_voter_cap(3, 2), 2);
        assert_eq!(queue_voter_cap(3, 3), 3);
        assert_eq!(queue_voter_cap(3, 5), 3);
        assert_eq!(queue_voter_cap(1, 5), 1);
        assert_eq!(queue_voter_cap(5, 5), 3);
    }

    #[test]
    fn suspect_does_not_change_preferred_leader() {
        let members = LiveMemberSet {
            members: vec![
                crate::mesh::types::MemberView {
                    node_id: "node-1".into(),
                    state: MemberState::Alive,
                    swim_addr: None,
                    mesh_tcp_addr: None,
                },
                crate::mesh::types::MemberView {
                    node_id: "node-2".into(),
                    state: MemberState::Suspect,
                    swim_addr: None,
                    mesh_tcp_addr: None,
                },
                crate::mesh::types::MemberView {
                    node_id: "node-3".into(),
                    state: MemberState::Alive,
                    swim_addr: None,
                    mesh_tcp_addr: None,
                },
            ],
        };
        let voters = BTreeSet::from([
            raft_node_id("node-1"),
            raft_node_id("node-2"),
            raft_node_id("node-3"),
        ]);
        let mut id_by_raft = HashMap::new();
        id_by_raft.insert(raft_node_id("node-1"), "node-1".into());
        id_by_raft.insert(raft_node_id("node-2"), "node-2".into());
        id_by_raft.insert(raft_node_id("node-3"), "node-3".into());
        let placed = placement_nodes(&voters, &id_by_raft);
        assert_eq!(placed, vec!["node-1", "node-2", "node-3"]);
        assert_eq!(preferred_leader_node(1, &placed).as_deref(), Some("node-2"));
        assert!(!node_is_alive(&members, "node-2"));
    }

    #[test]
    fn down_member_does_not_reshuffle_voter_placement() {
        let voters = BTreeSet::from([
            raft_node_id("node-1"),
            raft_node_id("node-2"),
            raft_node_id("node-3"),
        ]);
        let mut id_by_raft = HashMap::new();
        id_by_raft.insert(raft_node_id("node-1"), "node-1".into());
        id_by_raft.insert(raft_node_id("node-2"), "node-2".into());
        id_by_raft.insert(raft_node_id("node-3"), "node-3".into());
        let placed = placement_nodes(&voters, &id_by_raft);
        assert_eq!(preferred_leader_node(1, &placed).as_deref(), Some("node-2"));
        let without_down: Vec<String> = placed
            .iter()
            .filter(|n| n.as_str() != "node-2")
            .cloned()
            .collect();
        assert_ne!(
            preferred_leader_node(1, &without_down).as_deref(),
            Some("node-2")
        );
    }

    #[test]
    fn preferred_leader_spreads_by_shard() {
        let nodes = vec![
            "node-1".to_string(),
            "node-2".to_string(),
            "node-3".to_string(),
        ];
        assert_eq!(preferred_leader_node(0, &nodes).as_deref(), Some("node-1"));
        assert_eq!(preferred_leader_node(1, &nodes).as_deref(), Some("node-2"));
        assert_eq!(preferred_leader_node(2, &nodes).as_deref(), Some("node-3"));
        assert_eq!(preferred_leader_node(3, &nodes).as_deref(), Some("node-1"));
        assert_eq!(preferred_leader_node(7, &nodes).as_deref(), Some("node-2"));
        assert!(preferred_leader_node(0, &[]).is_none());
    }

    #[test]
    fn suspect_voter_is_not_removed() {
        let voters = BTreeSet::from([1, 2, 3]);
        let learners = BTreeSet::new();
        let alive = vec![1, 2];
        assert_eq!(
            next_membership_step(&voters, &learners, &alive, META_VOTER_CAP),
            None
        );
    }

    #[test]
    fn new_alive_node_joins_as_learner_first() {
        let voters = BTreeSet::from([1]);
        let learners = BTreeSet::new();
        let alive = vec![1, 2];
        assert_eq!(
            next_membership_step(&voters, &learners, &alive, META_VOTER_CAP),
            Some(MembershipStep::AddLearner(2))
        );
    }

    #[test]
    fn caught_up_learner_is_promoted_until_cap() {
        let voters = BTreeSet::from([1]);
        let learners = BTreeSet::from([2]);
        let alive = vec![1, 2];
        assert_eq!(
            next_membership_step(&voters, &learners, &alive, META_VOTER_CAP),
            Some(MembershipStep::PromoteVoter(2))
        );
    }

    #[test]
    fn queue_voter_cap_limits_promotion() {
        let voters = BTreeSet::from([1, 2]);
        let learners = BTreeSet::from([3]);
        let alive = vec![1, 2, 3];
        assert_eq!(next_membership_step(&voters, &learners, &alive, 2), None);
    }
}
