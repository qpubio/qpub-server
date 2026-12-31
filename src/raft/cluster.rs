//! Group 0 cluster mode: mesh-backed `RaftNetworkV2` and membership.

use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::io::Cursor;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use openraft::errors::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::impls::ChangeMembers;
use openraft::network::v2::RaftNetworkV2;
use openraft::network::{RPCOption, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, StreamAppendResult, VoteRequest,
    VoteResponse,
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
    raft_node_id, OpRaftRpcEnvelope, RaftMeshCall, StreamSnapshotError, StreamVoteError,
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
        let envelope = OpRaftRpcEnvelope::request(&self.state.node_id, correlation_id, body);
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
            Ok(Ok(Ok(env))) => Ok(env.body),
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
    let body = match envelope.body {
        RaftMeshCall::AppendEntries(rpc) => {
            let prev = rpc.prev_log_id;
            let wire: StreamAppendResult<MetaRaftConfig> = match raft.append_entries(rpc).await {
                Ok(result) => result.map_err(Into::into),
                Err(_) => match prev {
                    Some(id) => Err(openraft::raft::StreamAppendError::Conflict(id)),
                    None => Err(openraft::raft::StreamAppendError::HigherVote(
                        openraft::Vote::new(0, 0),
                    )),
                },
            };
            RaftMeshCall::AppendEntriesReply(wire)
        }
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
    OpRaftRpcEnvelope::response(&from, id, body)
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
    let envelope = OpRaftRpcEnvelope::request(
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
            RaftMeshCall::ForwardMetaReply(result) => result,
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
) -> Option<MembershipStep> {
    for id in alive_raft_ids {
        if !voters.contains(id) && !learners.contains(id) {
            return Some(MembershipStep::AddLearner(*id));
        }
    }
    if voters.len() < META_VOTER_CAP {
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
        match next_membership_step(&voters, &learners, &alive) {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn suspect_voter_is_not_removed() {
        let voters = BTreeSet::from([1, 2, 3]);
        let learners = BTreeSet::new();
        let alive = vec![1, 2];
        assert_eq!(next_membership_step(&voters, &learners, &alive), None);
    }

    #[test]
    fn new_alive_node_joins_as_learner_first() {
        let voters = BTreeSet::from([1]);
        let learners = BTreeSet::new();
        let alive = vec![1, 2];
        assert_eq!(
            next_membership_step(&voters, &learners, &alive),
            Some(MembershipStep::AddLearner(2))
        );
    }

    #[test]
    fn caught_up_learner_is_promoted_until_cap() {
        let voters = BTreeSet::from([1]);
        let learners = BTreeSet::from([2]);
        let alive = vec![1, 2];
        assert_eq!(
            next_membership_step(&voters, &learners, &alive),
            Some(MembershipStep::PromoteVoter(2))
        );
    }
}
