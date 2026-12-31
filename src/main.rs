mod api;
mod auth;
mod config;
mod ephemeral;
mod id;
mod mesh;
mod pubsub;
mod queue;
mod raft;

use std::net::SocketAddr;
use std::sync::Arc;

use arc_swap::ArcSwap;
use config::{ClusterMode, Config};
use mesh::raft_bridge::{channels, RaftRpcPending};
use mesh::types::LiveMemberSet;
use mesh::{spawn_mesh, MeshTls};
use raft::cluster::MetaClusterState;
use raft::node::{start_meta_group, MetaClusterStart};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    if let Err(err) = run().await {
        eprintln!("qpub-server: {err}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let cfg = Config::from_env();

    let (mesh_raft_lanes, mesh_raft_from_raft_rx, raft_mesh_inbound_rx) = channels();
    let raft_pending = Arc::new(RaftRpcPending::default());

    let members = Arc::new(ArcSwap::from_pointee(LiveMemberSet::default()));

    let cluster_start = if cfg.cluster_mode == ClusterMode::Cluster {
        let mesh_cfg = cfg.mesh.as_ref().expect("cluster mesh");
        let applied_index = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let current_leader = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let cluster = MetaClusterState::new(
            mesh_cfg.node_id.clone(),
            mesh_raft_lanes.clone(),
            Arc::clone(&raft_pending),
            Arc::clone(&members),
            applied_index,
            current_leader,
        );
        Some(MetaClusterStart {
            cluster,
            mesh_inbound_rx: raft_mesh_inbound_rx,
            bootstrap_voter: mesh_cfg.bootstrap && mesh_cfg.seeds.is_empty(),
        })
    } else {
        None
    };

    let meta = start_meta_group(&cfg.data_dir, cfg.fsync, cfg.hash_length, cluster_start).await?;
    let queue_store = raft::node::start_queue_group(&cfg.data_dir, cfg.fsync).await?;
    let queues = queue::service::QueueService::new(queue_store);
    queues.spawn_wheel();

    let (mesh, mesh_inbound) = if let Some(mesh_cfg) = cfg.mesh.clone() {
        let tls = Arc::new(
            MeshTls::load_or_generate(&cfg.data_dir, mesh_cfg.tls_insecure)
                .map_err(|e| format!("mesh tls: {e}"))?,
        );
        let attach = mesh::swim::MeshRaftAttach {
            from_raft: mesh_raft_from_raft_rx,
            to_raft_tx: mesh_raft_lanes.to_raft_tx.clone(),
            pending: Arc::clone(&raft_pending),
        };
        let spawn = spawn_mesh(mesh_cfg, tls, Arc::clone(&members), Some(attach));
        (Some(spawn.handle), Some(spawn.inbound_rx))
    } else {
        if cfg.cluster_mode == ClusterMode::Cluster {
            return Err("CLUSTER_MODE=cluster requires NODE_ID and mesh config".into());
        }
        (None, None)
    };

    let state = api::AppState::new(cfg, meta, queues, mesh);
    if let Some(mut mesh_inbound) = mesh_inbound {
        let hub = state.hub.clone();
        tokio::spawn(async move {
            while let Some(msg) = mesh_inbound.recv().await {
                hub.deliver_from_mesh(msg);
            }
        });
    }
    let control = tokio::net::TcpListener::bind(addr(state.cfg.port_control)).await?;
    let rest = tokio::net::TcpListener::bind(addr(state.cfg.port_rest)).await?;
    let websocket = tokio::net::TcpListener::bind(addr(state.cfg.port_websocket)).await?;
    eprintln!(
        "qpub-server listening control={} rest={} websocket={} control_auth={} hash_length={}",
        control.local_addr()?,
        rest.local_addr()?,
        websocket.local_addr()?,
        !state.cfg.control_token.is_empty(),
        state.cfg.hash_length
    );
    tokio::try_join!(
        axum::serve(control, api::control_router(state.clone())),
        axum::serve(rest, api::rest_router(state.clone())),
        axum::serve(
            websocket,
            api::ws_router(state).into_make_service_with_connect_info::<SocketAddr>(),
        ),
    )?;
    Ok(())
}

fn addr(port: u16) -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], port))
}
