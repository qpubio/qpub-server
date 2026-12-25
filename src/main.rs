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

use config::Config;

// One runtime for API I/O; Raft groups and the queue timing wheel use their own threads
// (see .cursor/rules/rust-engine-runtime.mdc — contract TestSlowConsumer on CI).
#[tokio::main(flavor = "current_thread")]
async fn main() {
    if let Err(err) = run().await {
        eprintln!("qpub-server: {err}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let cfg = Config::from_env();
    let meta = raft::node::start_meta_group(&cfg.data_dir, cfg.fsync, cfg.hash_length).await?;
    let queue_store = raft::node::start_queue_group(&cfg.data_dir, cfg.fsync).await?;
    let queues = queue::service::QueueService::new(queue_store);
    queues.spawn_wheel();
    let state = api::AppState::new(cfg, meta, queues);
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
