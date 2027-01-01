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
use std::sync::atomic::AtomicU64;
use std::sync::Arc;

use arc_swap::ArcSwap;
use config::{ClusterMode, Config};
use mesh::raft_bridge::{channels, RaftInboundRouter, RaftRpcPending};
use mesh::swim::{MeshQueueAttach, MeshRaftAttach};
use mesh::types::LiveMemberSet;
use mesh::{spawn_mesh, MeshTls};
use queue::cluster::{
    QueueClusterLanes, QueueRpcInbound, QueueRpcPending, QueueToMesh, QueueWakeInbound,
};
use queue::service::{QueueService, ShardInit};
use raft::cluster::{MetaClusterState, QueueShardClusterState};
use raft::node::{start_meta_group, start_queue_shard, MetaClusterStart, QueueShardStart};
use raft::rpc::GROUP_META;
use tokio::sync::mpsc;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    if let Err(err) = run().await {
        eprintln!("qpub-server: {err}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let cfg = Config::from_env();
    cfg.pin_queue_layout()?;

    let members = Arc::new(ArcSwap::from_pointee(LiveMemberSet::default()));
    let raft_pending = Arc::new(RaftRpcPending::default());
    let raft_inbound = Arc::new(RaftInboundRouter::default());
    let (raft_lanes, raft_from_raft_rx) = channels();

    let cluster_start = if cfg.cluster_mode == ClusterMode::Cluster {
        let mesh_cfg = cfg.mesh.as_ref().expect("cluster mesh");
        if mesh_cfg.bootstrap && !mesh_cfg.seeds.is_empty() {
            return Err("CLUSTER_BOOTSTRAP requires empty SEEDS".into());
        }
        let applied_index = Arc::new(AtomicU64::new(0));
        let current_leader = Arc::new(AtomicU64::new(0));
        let cluster = MetaClusterState::new(
            mesh_cfg.node_id.clone(),
            raft_lanes.clone(),
            Arc::clone(&raft_pending),
            Arc::clone(&members),
            applied_index,
            current_leader,
        );
        let (meta_in_tx, meta_in_rx) = mpsc::channel(1024);
        raft_inbound.register(GROUP_META, meta_in_tx);
        Some(MetaClusterStart {
            cluster,
            mesh_inbound_rx: meta_in_rx,
            bootstrap_voter: mesh_cfg.bootstrap,
        })
    } else {
        None
    };
    let meta = start_meta_group(&cfg.data_dir, cfg.fsync, cfg.hash_length, cluster_start).await?;

    let shard_count = cfg.queue_shard_count();
    let mut shard_inits: Vec<ShardInit> = Vec::with_capacity(shard_count);
    let mut queue_wiring: Option<(
        QueueClusterLanes,
        mpsc::Receiver<QueueToMesh>,
        Arc<QueueRpcPending>,
    )> = None;

    if cfg.cluster_mode == ClusterMode::Cluster {
        let mesh_cfg = cfg.mesh.as_ref().expect("cluster mesh");
        let (queue_to_mesh_tx, queue_to_mesh_rx) = mpsc::channel(256);
        let queue_pending = Arc::new(QueueRpcPending::default());
        let lanes = QueueClusterLanes {
            node_id: mesh_cfg.node_id.clone(),
            to_mesh: queue_to_mesh_tx,
            pending: Arc::clone(&queue_pending),
        };
        let bootstrap_voter = mesh_cfg.bootstrap;
        for shard in 0..shard_count {
            let group_id = (shard + 1) as u64;
            let current_leader = Arc::new(AtomicU64::new(0));
            let cl = QueueShardClusterState::new(
                mesh_cfg.node_id.clone(),
                shard,
                group_id,
                cfg.raft_replicas,
                raft_lanes.clone(),
                Arc::clone(&raft_pending),
                Arc::clone(&members),
                current_leader,
            );
            let (shard_in_tx, shard_in_rx) = mpsc::channel(1024);
            raft_inbound.register(group_id, shard_in_tx);
            let store = start_queue_shard(
                &cfg.data_dir,
                cfg.fsync,
                QueueShardStart {
                    cluster: cl.clone(),
                    mesh_inbound_rx: shard_in_rx,
                    bootstrap_voter,
                },
            )
            .await?;
            shard_inits.push(ShardInit {
                store,
                cluster: Some(cl),
            });
        }
        queue_wiring = Some((lanes, queue_to_mesh_rx, queue_pending));
    } else {
        let store = raft::node::start_queue_group(&cfg.data_dir, cfg.fsync).await?;
        shard_inits.push(ShardInit {
            store,
            cluster: None,
        });
    }

    let (queue_rpc_in_tx, mut queue_rpc_in_rx) = mpsc::channel::<QueueRpcInbound>(1024);
    let (queue_wake_in_tx, mut queue_wake_in_rx) = mpsc::channel::<QueueWakeInbound>(1024);

    let queues = QueueService::new_sharded(
        shard_inits,
        queue_wiring.as_ref().map(|(lanes, _, _)| lanes.clone()),
    );
    queues.spawn_wheel();

    let (mesh, mesh_inbound) = if let Some(mesh_cfg) = cfg.mesh.clone() {
        let tls = Arc::new(
            MeshTls::load_or_generate(&cfg.data_dir, mesh_cfg.tls_insecure)
                .map_err(|e| format!("mesh tls: {e}"))?,
        );
        let queue_attach = queue_wiring.map(|(_, to_mesh_rx, qpending)| MeshQueueAttach {
            from_service: to_mesh_rx,
            pending: qpending,
            rpc_inbound_tx: queue_rpc_in_tx.clone(),
            wake_inbound_tx: queue_wake_in_tx.clone(),
        });
        let attach = MeshRaftAttach {
            from_raft: raft_from_raft_rx,
            inbound: Arc::clone(&raft_inbound),
            pending: Arc::clone(&raft_pending),
            queue: queue_attach,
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

    {
        let queues = state.queues.clone();
        tokio::spawn(async move {
            while let Some(inbound) = queue_rpc_in_rx.recv().await {
                let queues = queues.clone();
                tokio::spawn(async move {
                    let reply = queues.handle_forwarded(inbound.envelope).await;
                    let _ = inbound.reply.send(reply);
                });
            }
        });
    }
    {
        let queues = state.queues.clone();
        tokio::spawn(async move {
            while let Some(wake) = queue_wake_in_rx.recv().await {
                queues.handle_wake(wake.tenant, wake.queue).await;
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
