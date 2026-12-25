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
use openraft::type_config::alias::{SnapshotOf, VoteOf};
use openraft::AnyError;
use openraft::{NodeInfo, Vote};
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

#[derive(Clone)]
pub struct MetaClusterState {
    pub node_id: String,
    pub raft_id: u64,
    pub lanes: RaftMeshLanes,
    pub pending: Arc<RaftRpcPending>,
    pub id_by_raft: Arc<std::sync::Mutex<HashMap<u64, String>>>,
    pub raft_by_id: Arc<std::sync::Mutex<HashMap<String, u64>>>,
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
        let mut raft_by_id = HashMap::new();
        id_by_raft.insert(raft_id, node_id.clone());
        raft_by_id.insert(node_id.clone(), raft_id);
        Self {
            node_id,
            raft_id,
            lanes,
            pending,
            id_by_raft: Arc::new(std::sync::Mutex::new(id_by_raft)),
            raft_by_id: Arc::new(std::sync::Mutex::new(raft_by_id)),
            applied_index,
            current_leader,
            members,
        }
    }

    pub fn refresh_node_maps(&self, members: &LiveMemberSet) {
        let mut id_by_raft = self.id_by_raft.lock().expect("id_by_raft");
        let mut raft_by_id = self.raft_by_id.lock().expect("raft_by_id");
        for m in &members.members {
            if m.state != MemberState::Alive {
                continue;
            }
            let rid = raft_node_id(&m.node_id);
            id_by_raft.insert(rid, m.node_id.clone());
            raft_by_id.insert(m.node_id.clone(), rid);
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
    ) -> Result<RaftMeshCall, RPCError<MetaRaftConfig>> {
        let peer = self.state.peer_for_raft(self.target).ok_or_else(|| {
            RPCError::Unreachable(Unreachable::new(&AnyError::error("unknown raft peer")))
        })?;
        let correlation_id = self.state.pending.next_correlation();
        let envelope = OpRaftRpcEnvelope::request(&self.state.node_id, correlation_id, body);
        let (reply_tx, reply_rx) = oneshot::channel();
        self.state.pending.register(correlation_id, reply_tx);
        self.state
            .lanes
            .to_mesh
            .send(RpcToMesh::Send { peer, envelope })
            .await
            .map_err(|_| RPCError::Unreachable(Unreachable::new(&AnyError::error("mesh down"))))?;
        let env = reply_rx
            .await
            .map_err(|_| RPCError::Unreachable(Unreachable::new(&AnyError::error("mesh dropped"))))?
            .map_err(|_| RPCError::Unreachable(Unreachable::new(&AnyError::error("rpc failed"))))?;
        Ok(env.body)
    }
}

impl RaftNetworkV2<MetaRaftConfig> for MeshRaftNetwork {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<MetaRaftConfig>,
        _option: RPCOption,
    ) -> Result<AppendResult<MetaRaftConfig>, RPCError<MetaRaftConfig>> {
        let reply = self.round_trip(RaftMeshCall::AppendEntries(rpc)).await?;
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
        _option: RPCOption,
    ) -> Result<VoteResponse<MetaRaftConfig>, RPCError<MetaRaftConfig>> {
        let reply = self.round_trip(RaftMeshCall::Vote(rpc)).await?;
        match reply {
            RaftMeshCall::VoteReply(Ok(resp)) => Ok(resp),
            RaftMeshCall::VoteReply(Err(_)) => Err(RPCError::Unreachable(Unreachable::new(
                &AnyError::error("vote rejected"),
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
        _cancel: impl Future<Output = ReplicationClosed> + openraft::OptionalSend + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<MetaRaftConfig>, StreamingError<MetaRaftConfig>> {
        let data = snapshot.snapshot.into_inner();
        let reply = self
            .round_trip(RaftMeshCall::InstallSnapshot {
                vote,
                meta: snapshot.meta,
                data,
            })
            .await
            .map_err(|e| {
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

pub async fn handle_inbound_rpc(
    raft: &MetaRaft,
    from_peer: &str,
    envelope: OpRaftRpcEnvelope,
) -> OpRaftRpcEnvelope {
    let id = envelope.correlation_id;
    let from = from_peer.to_string();
    let body = match envelope.body {
        RaftMeshCall::AppendEntries(rpc) => {
            let wire: StreamAppendResult<MetaRaftConfig> = match raft.append_entries(rpc).await {
                Ok(result) => result.map_err(Into::into),
                Err(_) => Err(openraft::raft::StreamAppendError::HigherVote(Vote::new(
                    0, 0,
                ))),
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
        _ => RaftMeshCall::ForwardMetaReply(Err(ApplyError::InvalidTenant)),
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
        .ok_or(ApplyError::InvalidTenant)?;
    let correlation_id = state.pending.next_correlation();
    let envelope = OpRaftRpcEnvelope::request(
        &state.node_id,
        correlation_id,
        RaftMeshCall::ForwardMeta { cmd },
    );
    let (reply_tx, reply_rx) = oneshot::channel();
    state.pending.register(correlation_id, reply_tx);
    state
        .lanes
        .to_mesh
        .send(RpcToMesh::Send { peer, envelope })
        .await
        .map_err(|_| ApplyError::InvalidTenant)?;
    let env = reply_rx
        .await
        .map_err(|_| ApplyError::InvalidTenant)?
        .map_err(|_| ApplyError::InvalidTenant)?;
    match env.body {
        RaftMeshCall::ForwardMetaReply(result) => result,
        _ => Err(ApplyError::InvalidTenant),
    }
}

pub async fn sync_membership_loop(raft: MetaRaft, state: MetaClusterState) {
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    loop {
        interval.tick().await;
        let members = state.members.load_full();
        state.refresh_node_maps(&members);
        let leader = raft.current_leader().await;
        if let Some(leader) = leader {
            state.current_leader.store(leader, Ordering::Relaxed);
        }
        if leader != Some(state.raft_id) {
            continue;
        }
        let alive: Vec<_> = members
            .members
            .iter()
            .filter(|m| m.state == MemberState::Alive)
            .collect();
        if alive.is_empty() {
            continue;
        }
        for m in &alive {
            let rid = raft_node_id(&m.node_id);
            let node = NodeInfo::default();
            let _ = raft.add_learner(rid, node, false).await;
        }
        let voter_ids: BTreeSet<u64> = alive
            .iter()
            .take(3)
            .map(|m| raft_node_id(&m.node_id))
            .collect();
        if voter_ids.len() >= 2 {
            let _ = raft
                .change_membership(ChangeMembers::ReplaceAllVoters(voter_ids), false)
                .await;
        }
    }
}

pub async fn drain_mesh_inbound(
    raft: MetaRaft,
    mut rx: mpsc::Receiver<RpcToRaft>,
    _cluster: MetaClusterState,
) {
    while let Some(msg) = rx.recv().await {
        let reply_body = handle_inbound_rpc(&raft, &msg.from_peer, msg.envelope).await;
        let _ = msg.reply.send(reply_body);
    }
}
