//! SWIM membership (`foca`) on a dedicated thread — UDP :8152 by default.

use std::collections::{BinaryHeap, HashMap, HashSet};
use std::net::SocketAddr;
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arc_swap::ArcSwap;
use bytes::{BufMut, Bytes, BytesMut};
use foca::{
    AccumulatingRuntime, Config, Foca, Member, OwnedNotification, PostcardCodec, State, Timer,
};
use rand::rngs::StdRng;
use rand::RngExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::mpsc;
use tokio::time::{sleep_until, Instant};
use tokio_rustls::TlsConnector;

use crate::config::MeshRuntimeConfig;
use crate::id::TenantId;

use super::bridge::{InboundMeshMsg, MeshCluster, MeshCommand};
use super::interest::RemoteInterest;
use super::metrics::MeshMetrics;
use super::ops::{decode_interest, decode_msg, encode_interest};
use super::raft_bridge::{RaftInboundRouter, RaftRpcPending, RpcToMesh, RpcToRaft};
use super::tls::MeshTls;
use super::transport::{FrameDecoder, FrameType, MeshFrame};
use super::types::{LiveMemberSet, MemberState, MemberView, SeedSpec};
use super::MeshHandle;
use crate::queue::cluster::{
    decode_wake, encode_wake, QueueRpcEnvelope, QueueRpcInbound, QueueRpcPending, QueueToMesh,
    QueueWakeInbound,
};
use crate::raft::rpc::OpRaftRpcEnvelope;

const INTEREST_DEBOUNCE: Duration = Duration::from_millis(250);

pub struct MeshRaftAttach {
    pub from_raft: mpsc::Receiver<RpcToMesh>,
    pub inbound: Arc<RaftInboundRouter>,
    pub pending: Arc<RaftRpcPending>,
    pub queue: Option<MeshQueueAttach>,
}

pub struct MeshQueueAttach {
    pub from_service: mpsc::Receiver<QueueToMesh>,
    pub pending: Arc<QueueRpcPending>,
    pub rpc_inbound_tx: mpsc::Sender<QueueRpcInbound>,
    pub wake_inbound_tx: mpsc::Sender<QueueWakeInbound>,
}

pub struct MeshSpawn {
    pub handle: MeshHandle,
    pub inbound_rx: mpsc::Receiver<InboundMeshMsg>,
}

#[derive(Clone)]
struct MeshCtx {
    remote: Arc<Mutex<RemoteInterest>>,
    metrics: Arc<MeshMetrics>,
    inbound: mpsc::Sender<InboundMeshMsg>,
    raft_inbound: Option<Arc<RaftInboundRouter>>,
    raft_pending: Option<Arc<RaftRpcPending>>,
    queue_pending: Option<Arc<QueueRpcPending>>,
    queue_rpc_inbound: Option<mpsc::Sender<QueueRpcInbound>>,
    queue_wake_inbound: Option<mpsc::Sender<QueueWakeInbound>>,
}

#[derive(Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SwimIdentity {
    pub node_id: String,
    pub swim_addr: SocketAddr,
    pub mesh_tcp_addr: SocketAddr,
    pub bump: u64,
}

impl std::fmt::Debug for SwimIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SwimIdentity")
            .field("node_id", &self.node_id)
            .field("swim_addr", &self.swim_addr)
            .field("mesh_tcp_addr", &self.mesh_tcp_addr)
            .field("bump", &self.bump)
            .finish()
    }
}

impl SwimIdentity {
    pub fn new(cfg: &MeshRuntimeConfig) -> Self {
        let swim_addr = SocketAddr::from((cfg.advertise_ip, cfg.port_mesh_udp));
        let mesh_tcp_addr = SocketAddr::from((cfg.advertise_ip, cfg.port_mesh_tcp));
        Self {
            node_id: cfg.node_id.clone(),
            swim_addr,
            mesh_tcp_addr,
            bump: secs_since_epoch(),
        }
    }

    pub fn from_seed(seed: &SeedSpec) -> Self {
        Self {
            node_id: seed
                .node_id
                .clone()
                .unwrap_or_else(|| format!("seed-{}", seed.swim_addr)),
            swim_addr: seed.swim_addr,
            mesh_tcp_addr: seed.mesh_tcp_addr,
            bump: 0,
        }
    }
}

impl foca::Identity for SwimIdentity {
    type Addr = SocketAddr;

    fn renew(&self) -> Option<Self> {
        Some(Self {
            node_id: self.node_id.clone(),
            swim_addr: self.swim_addr,
            mesh_tcp_addr: self.mesh_tcp_addr,
            bump: self.bump.wrapping_add(1),
        })
    }

    fn addr(&self) -> SocketAddr {
        self.swim_addr
    }

    fn win_addr_conflict(&self, adversary: &Self) -> bool {
        self.bump > adversary.bump
    }
}

enum SwimInput {
    Data(Bytes),
    Announce(SwimIdentity),
    Event(Timer<SwimIdentity>),
}

enum SwimPeerEvent {
    Up(SwimIdentity),
    Down(String),
}

pub fn spawn(
    cfg: MeshRuntimeConfig,
    tls: Arc<MeshTls>,
    members: Arc<ArcSwap<LiveMemberSet>>,
    raft_attach: Option<MeshRaftAttach>,
) -> MeshSpawn {
    let members_thread = Arc::clone(&members);
    let seeds = cfg.seeds.clone();

    let remote = Arc::new(Mutex::new(RemoteInterest::default()));
    let metrics = Arc::new(MeshMetrics::default());
    let (inbound_tx, inbound_rx) = mpsc::channel(4096);
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();

    let cluster = MeshCluster {
        remote: Arc::clone(&remote),
        metrics: Arc::clone(&metrics),
        cmd_tx: cmd_tx.clone(),
    };

    let ctx = MeshCtx {
        remote: Arc::clone(&remote),
        metrics: Arc::clone(&metrics),
        inbound: inbound_tx,
        raft_inbound: raft_attach.as_ref().map(|a| Arc::clone(&a.inbound)),
        raft_pending: raft_attach.as_ref().map(|a| Arc::clone(&a.pending)),
        queue_pending: raft_attach
            .as_ref()
            .and_then(|a| a.queue.as_ref().map(|q| Arc::clone(&q.pending))),
        queue_rpc_inbound: raft_attach
            .as_ref()
            .and_then(|a| a.queue.as_ref().map(|q| q.rpc_inbound_tx.clone())),
        queue_wake_inbound: raft_attach
            .as_ref()
            .and_then(|a| a.queue.as_ref().map(|q| q.wake_inbound_tx.clone())),
    };
    let (raft_from_raft, queue_from_service) = match raft_attach {
        Some(a) => {
            let MeshRaftAttach {
                from_raft, queue, ..
            } = a;
            (Some(from_raft), queue.map(|q| q.from_service))
        }
        None => (None, None),
    };

    let (peer_tx, peer_rx) = mpsc::unbounded_channel::<SwimPeerEvent>();
    let swim_cfg = cfg.clone();
    let swim_members = Arc::clone(&members_thread);
    let swim_remote = Arc::clone(&remote);
    let swim_seeds = seeds.clone();
    std::thread::Builder::new()
        .name(format!("swim-{}", cfg.node_id))
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("swim runtime");
            if let Err(err) = rt.block_on(run_swim(
                swim_cfg,
                swim_members,
                swim_seeds,
                swim_remote,
                peer_tx,
            )) {
                eprintln!("swim thread: {err}");
            }
        })
        .expect("spawn swim thread");

    std::thread::Builder::new()
        .name(format!("mesh-{}", cfg.node_id))
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("mesh runtime");
            if let Err(err) = rt.block_on(run_mesh(
                cfg,
                tls,
                ctx,
                cmd_rx,
                raft_from_raft,
                queue_from_service,
                peer_rx,
            )) {
                eprintln!("mesh thread: {err}");
            }
        })
        .expect("spawn mesh thread");

    MeshSpawn {
        handle: MeshHandle {
            members,
            cluster: Some(cluster),
        },
        inbound_rx,
    }
}

async fn run_swim(
    cfg: MeshRuntimeConfig,
    members: Arc<ArcSwap<LiveMemberSet>>,
    seeds: Vec<SeedSpec>,
    remote: Arc<Mutex<RemoteInterest>>,
    peer_tx: mpsc::UnboundedSender<SwimPeerEvent>,
) -> Result<(), Box<dyn std::error::Error>> {
    let identity = SwimIdentity::new(&cfg);
    let swim_bind = SocketAddr::from((cfg.bind_ip, cfg.port_mesh_udp));

    let rng: StdRng = rand::make_rng();
    let mut foca_cfg = Config::new_lan(NonZeroU32::new(3).unwrap());
    // Local clusters should mark failed peers down within ~2s (P9 live gate).
    foca_cfg.probe_period = Duration::from_millis(300);
    foca_cfg.probe_rtt = Duration::from_millis(100);
    foca_cfg.suspect_to_down_after = Duration::from_millis(400);
    let buf_len = foca_cfg.max_packet_size.get();
    let mut recv_buf = vec![0u8; buf_len];

    let mut foca = Foca::new(identity.clone(), foca_cfg, rng, PostcardCodec);
    let socket = Arc::new(UdpSocket::bind(swim_bind).await?);
    eprintln!("mesh swim bind={swim_bind} node_id={}", cfg.node_id);

    let (tx_send, mut rx_send) = mpsc::channel::<(SocketAddr, Bytes)>(256);
    let write_sock = Arc::clone(&socket);
    tokio::spawn(async move {
        while let Some((dst, data)) = rx_send.recv().await {
            let _ = write_sock.send_to(&data, dst).await;
        }
    });

    let (tx_foca, mut rx_foca) = mpsc::channel(256);
    let scheduler = launch_scheduler(tx_foca.clone()).await;

    let mut runtime = AccumulatingRuntime::new();
    let self_id = cfg.node_id.clone();
    let local_identity = identity.clone();
    tokio::spawn(async move {
        publish_members(&self_id, &local_identity, &foca, &members);
        loop {
            let Some(input) = rx_foca.recv().await else {
                break;
            };
            let _ = match input {
                SwimInput::Event(timer) => foca.handle_timer(timer, &mut runtime),
                SwimInput::Data(data) => foca.handle_data(&data, &mut runtime),
                SwimInput::Announce(dst) => foca.announce(dst, &mut runtime),
            };

            while let Some((dst, data)) = runtime.to_send() {
                let _ = tx_send.send((foca::Identity::addr(&dst), data)).await;
            }
            let now = Instant::now();
            while let Some((delay, event)) = runtime.to_schedule() {
                let _ = scheduler.send((now + delay, event));
            }

            let mut membership_changed = false;
            while let Some(notification) = runtime.to_notify() {
                match notification {
                    OwnedNotification::MemberUp(id) => {
                        membership_changed = true;
                        if id.node_id != self_id {
                            let _ = peer_tx.send(SwimPeerEvent::Up(id.clone()));
                        }
                    }
                    OwnedNotification::MemberDown(id) => {
                        membership_changed = true;
                        remote.lock().expect("remote").drop_peer(&id.node_id);
                        let _ = peer_tx.send(SwimPeerEvent::Down(id.node_id.clone()));
                    }
                    _ => {}
                }
            }
            if membership_changed {
                publish_members(&self_id, &local_identity, &foca, &members);
            }
        }
    });

    for seed in seeds {
        let dst = SwimIdentity::from_seed(&seed);
        let _ = tx_foca.send(SwimInput::Announce(dst)).await;
    }

    let mut databuf = BytesMut::new();
    loop {
        let (len, _) = socket.recv_from(&mut recv_buf).await?;
        databuf.put_slice(&recv_buf[..len]);
        let _ = tx_foca
            .send(SwimInput::Data(databuf.split().freeze()))
            .await;
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_mesh(
    cfg: MeshRuntimeConfig,
    tls: Arc<MeshTls>,
    ctx: MeshCtx,
    mut cmd_rx: mpsc::UnboundedReceiver<MeshCommand>,
    raft_from_raft: Option<mpsc::Receiver<RpcToMesh>>,
    queue_from_service: Option<mpsc::Receiver<QueueToMesh>>,
    mut peer_rx: mpsc::UnboundedReceiver<SwimPeerEvent>,
) -> Result<(), Box<dyn std::error::Error>> {
    let tcp_bind = SocketAddr::from((cfg.bind_ip, cfg.port_mesh_tcp));
    eprintln!("mesh tcp_bind={tcp_bind} node_id={}", cfg.node_id);

    let tcp_peers: Arc<tokio::sync::Mutex<HashMap<String, PeerLink>>> =
        Arc::new(tokio::sync::Mutex::new(HashMap::new()));
    let tls_accept = tls.server_acceptor();
    let tls_connect = TlsConnector::from(Arc::clone(&tls.client));
    let inbound_ctx = ctx.clone();
    let inbound_local_id = cfg.node_id.clone();

    tokio::spawn(async move {
        let listener = TcpListener::bind(tcp_bind).await.expect("mesh tcp bind");
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                continue;
            };
            let acceptor = tls_accept.clone();
            let mesh = inbound_ctx.clone();
            let local_id = inbound_local_id.clone();
            tokio::spawn(async move {
                let Ok(tls_stream) = acceptor.accept(stream).await else {
                    return;
                };
                if let Err(err) = serve_inbound(tls_stream, mesh, &local_id).await {
                    eprintln!("mesh inbound: {err}");
                }
            });
        }
    });

    if let Some(mut from_raft) = raft_from_raft {
        let peers_out = Arc::clone(&tcp_peers);
        let metrics_out = Arc::clone(&ctx.metrics);
        let pending_out = ctx.raft_pending.clone().expect("raft pending");
        tokio::spawn(async move {
            while let Some(job) = from_raft.recv().await {
                let RpcToMesh::Send { peer, envelope } = job;
                let correlation_id = envelope.correlation_id;
                let Ok(payload) = envelope.encode() else {
                    pending_out.fail(correlation_id);
                    continue;
                };
                let wire = MeshFrame::op_raft_rpc(payload).encode();
                let tx = {
                    let guard = peers_out.lock().await;
                    guard.get(&peer).map(|link| link.write_tx.clone())
                };
                let pending_out = pending_out.clone();
                let metrics_out = Arc::clone(&metrics_out);
                tokio::spawn(async move {
                    let sent = match tx {
                        Some(tx) => tx.send(wire).await.is_ok(),
                        None => false,
                    };
                    if sent {
                        metrics_out.record_sent(&peer, FrameType::OpRaftRpc);
                    } else {
                        pending_out.fail(correlation_id);
                    }
                });
            }
        });
    }

    if let Some(mut from_service) = queue_from_service {
        let peers_out = Arc::clone(&tcp_peers);
        let metrics_out = Arc::clone(&ctx.metrics);
        let pending_out = ctx.queue_pending.clone().expect("queue pending");
        tokio::spawn(async move {
            while let Some(job) = from_service.recv().await {
                match job {
                    QueueToMesh::Rpc { peer, envelope } => {
                        let correlation_id = envelope.correlation_id;
                        let Ok(payload) = envelope.encode() else {
                            pending_out.fail(correlation_id);
                            continue;
                        };
                        let wire = MeshFrame::op_queue_rpc(payload).encode();
                        let guard = peers_out.lock().await;
                        let sent = guard
                            .get(&peer)
                            .is_some_and(|link| link.write_tx.try_send(wire).is_ok());
                        drop(guard);
                        if sent {
                            metrics_out.record_sent(&peer, FrameType::OpQueueRpc);
                        } else {
                            pending_out.fail(correlation_id);
                        }
                    }
                    QueueToMesh::Wake { tenant, queue } => {
                        let payload = encode_wake(tenant, &queue);
                        let wire = MeshFrame::op_queue_wake(payload).encode();
                        let links: Vec<(String, mpsc::Sender<Vec<u8>>)> = {
                            let guard = peers_out.lock().await;
                            guard
                                .iter()
                                .map(|(id, link)| (id.clone(), link.write_tx.clone()))
                                .collect()
                        };
                        for (id, tx) in links {
                            if tx.send(wire.clone()).await.is_ok() {
                                metrics_out.record_sent(&id, FrameType::OpQueueWake);
                            }
                        }
                    }
                }
            }
        });
    }

    let debounce_peers = Arc::clone(&tcp_peers);
    let debounce_ctx = ctx.clone();
    tokio::spawn(async move {
        run_interest_debounce(&mut cmd_rx, debounce_peers, debounce_ctx).await;
    });

    // Heartbeat on TCP mesh
    let hb_peers = Arc::clone(&tcp_peers);
    let hb_node = cfg.node_id.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(2));
        loop {
            interval.tick().await;
            let frame = MeshFrame::heartbeat(hb_node.as_bytes()).encode();
            let peers = hb_peers.lock().await;
            for link in peers.values() {
                let _ = link.write_tx.try_send(frame.clone());
            }
        }
    });

    let self_id = cfg.node_id.clone();
    while let Some(event) = peer_rx.recv().await {
        match event {
            SwimPeerEvent::Up(id) => {
                let peers = Arc::clone(&tcp_peers);
                let connector = tls_connect.clone();
                let mesh = ctx.clone();
                let local = self_id.clone();
                tokio::spawn(async move {
                    connect_peer(id, connector, peers, mesh, local).await;
                });
            }
            SwimPeerEvent::Down(node_id) => {
                tcp_peers.lock().await.remove(&node_id);
            }
        }
    }
    Ok(())
}

struct PeerLink {
    write_tx: mpsc::Sender<Vec<u8>>,
}

async fn connect_peer(
    peer: SwimIdentity,
    connector: TlsConnector,
    peers: Arc<tokio::sync::Mutex<HashMap<String, PeerLink>>>,
    ctx: MeshCtx,
    local_node_id: String,
) {
    if peers.lock().await.contains_key(&peer.node_id) {
        return;
    }
    let node_id = peer.node_id.clone();
    let addr = peer.mesh_tcp_addr;
    let Ok(stream) = TcpStream::connect(addr).await else {
        return;
    };
    let server_name = rustls::pki_types::ServerName::try_from("qpub-mesh".to_string())
        .unwrap_or_else(|_| rustls::pki_types::ServerName::try_from("localhost").unwrap());
    let Ok(tls) = connector.connect(server_name, stream).await else {
        return;
    };
    let (read_half, write_half) = tokio::io::split(tls);
    let (write_tx, write_rx) = mpsc::channel::<Vec<u8>>(1024);
    peers.lock().await.insert(
        node_id.clone(),
        PeerLink {
            write_tx: write_tx.clone(),
        },
    );

    let _ = write_tx.try_send(MeshFrame::ping().encode());
    let _ = write_tx.try_send(MeshFrame::heartbeat(local_node_id.as_bytes()).encode());
    tokio::spawn(peer_writer(
        write_half,
        write_rx,
        Arc::clone(&peers),
        node_id.clone(),
        write_tx.clone(),
    ));
    tokio::spawn(peer_reader(read_half, node_id, ctx, write_tx, peers));
}

async fn drop_peer_link(
    peers: &tokio::sync::Mutex<HashMap<String, PeerLink>>,
    node_id: &str,
    write_tx: &mpsc::Sender<Vec<u8>>,
) {
    let mut guard = peers.lock().await;
    if guard
        .get(node_id)
        .is_some_and(|link| link.write_tx.same_channel(write_tx))
    {
        guard.remove(node_id);
    }
}

async fn peer_writer(
    mut writer: tokio::io::WriteHalf<tokio_rustls::client::TlsStream<TcpStream>>,
    mut write_rx: mpsc::Receiver<Vec<u8>>,
    peers: Arc<tokio::sync::Mutex<HashMap<String, PeerLink>>>,
    node_id: String,
    write_tx: mpsc::Sender<Vec<u8>>,
) {
    while let Some(bytes) = write_rx.recv().await {
        if writer.write_all(&bytes).await.is_err() {
            break;
        }
    }
    drop_peer_link(&peers, &node_id, &write_tx).await;
}

async fn peer_reader(
    mut reader: tokio::io::ReadHalf<tokio_rustls::client::TlsStream<TcpStream>>,
    node_id: String,
    ctx: MeshCtx,
    reply_tx: mpsc::Sender<Vec<u8>>,
    peers: Arc<tokio::sync::Mutex<HashMap<String, PeerLink>>>,
) {
    let mut dec = FrameDecoder::default();
    let mut read_buf = [0u8; 4096];
    loop {
        match reader.read(&mut read_buf).await {
            Ok(0) => break,
            Ok(n) => {
                dec.push(&read_buf[..n]);
                while let Ok(Some(frame)) = dec.next_frame() {
                    if let Err(err) =
                        dispatch_frame(frame, node_id.as_str(), &ctx, Some(reply_tx.clone())).await
                    {
                        eprintln!("mesh peer_reader {node_id}: {err}");
                    }
                }
            }
            Err(_) => break,
        }
    }
    drop_peer_link(&peers, &node_id, &reply_tx).await;
}

async fn serve_inbound(
    tls: tokio_rustls::server::TlsStream<TcpStream>,
    ctx: MeshCtx,
    local_node_id: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let (mut reader, write_half) = tokio::io::split(tls);
    let (write_tx, write_rx) = mpsc::channel::<Vec<u8>>(1024);
    tokio::spawn(inbound_writer(write_half, write_rx));
    let _ = write_tx.try_send(MeshFrame::heartbeat(local_node_id.as_bytes()).encode());
    let mut dec = FrameDecoder::default();
    let mut read_buf = [0u8; 4096];
    let mut peer_id: Option<String> = None;
    loop {
        let n = reader.read(&mut read_buf).await?;
        if n == 0 {
            break;
        }
        dec.push(&read_buf[..n]);
        while let Some(frame) = dec.next_frame()? {
            if matches!(frame.frame_type, FrameType::Heartbeat) && !frame.payload.is_empty() {
                peer_id = Some(String::from_utf8_lossy(&frame.payload).into_owned());
            }
            let peer = peer_id.as_deref().unwrap_or("unknown-peer");
            if matches!(
                frame.frame_type,
                FrameType::OpSub
                    | FrameType::OpUnsub
                    | FrameType::OpMsg
                    | FrameType::OpRaftRpc
                    | FrameType::OpQueueRpc
                    | FrameType::OpQueueWake
            ) && peer_id.is_none()
            {
                continue;
            }
            let is_ping = frame.frame_type == FrameType::Ping;
            dispatch_frame(frame, peer, &ctx, Some(write_tx.clone())).await?;
            if is_ping {
                let _ = write_tx.try_send(MeshFrame::pong().encode());
            }
        }
    }
    Ok(())
}

async fn inbound_writer(
    mut writer: tokio::io::WriteHalf<tokio_rustls::server::TlsStream<TcpStream>>,
    mut write_rx: mpsc::Receiver<Vec<u8>>,
) {
    while let Some(bytes) = write_rx.recv().await {
        if writer.write_all(&bytes).await.is_err() {
            break;
        }
    }
}

async fn dispatch_frame(
    frame: MeshFrame,
    peer_id: &str,
    ctx: &MeshCtx,
    reply_tx: Option<mpsc::Sender<Vec<u8>>>,
) -> Result<(), Box<dyn std::error::Error>> {
    match frame.frame_type {
        FrameType::Ping => {
            return Ok(());
        }
        FrameType::Pong => return Ok(()),
        FrameType::Heartbeat => {
            let _ = peer_id;
            return Ok(());
        }
        FrameType::OpRaftRpc => {
            ctx.metrics.record_recv(peer_id, FrameType::OpRaftRpc);
            let Ok(env) = OpRaftRpcEnvelope::decode(&frame.payload) else {
                return Ok(());
            };
            if env.is_response {
                if let Some(pending) = &ctx.raft_pending {
                    let _ = pending.complete_response(env);
                }
                return Ok(());
            }
            let Some(router) = &ctx.raft_inbound else {
                return Ok(());
            };
            let Some(tx) = router.sender_for(env.group_id) else {
                return Ok(());
            };
            let (done_tx, reply_rx) = tokio::sync::oneshot::channel();
            if tx
                .try_send(RpcToRaft {
                    from_peer: peer_id.to_string(),
                    envelope: env,
                    reply: done_tx,
                })
                .is_err()
            {
                return Ok(());
            }
            if let Some(out) = reply_tx {
                tokio::spawn(async move {
                    if let Ok(resp) = reply_rx.await {
                        if let Ok(payload) = resp.encode() {
                            let _ = out.send(MeshFrame::op_raft_rpc(payload).encode()).await;
                        }
                    }
                });
            }
            return Ok(());
        }
        FrameType::OpQueueRpc => {
            ctx.metrics.record_recv(peer_id, FrameType::OpQueueRpc);
            let Ok(env) = QueueRpcEnvelope::decode(&frame.payload) else {
                return Ok(());
            };
            if env.is_response {
                if let Some(pending) = &ctx.queue_pending {
                    let _ = pending.complete_response(env);
                }
                return Ok(());
            }
            let Some(tx) = &ctx.queue_rpc_inbound else {
                return Ok(());
            };
            let (done_tx, reply_rx) = tokio::sync::oneshot::channel();
            if tx
                .try_send(QueueRpcInbound {
                    envelope: env,
                    reply: done_tx,
                })
                .is_err()
            {
                return Ok(());
            }
            if let Some(out) = reply_tx {
                tokio::spawn(async move {
                    if let Ok(resp) = reply_rx.await {
                        if let Ok(payload) = resp.encode() {
                            let _ = out.try_send(MeshFrame::op_queue_rpc(payload).encode());
                        }
                    }
                });
            }
            return Ok(());
        }
        FrameType::OpQueueWake => {
            ctx.metrics.record_recv(peer_id, FrameType::OpQueueWake);
            if let Some((tenant, queue)) = decode_wake(&frame.payload) {
                if let Some(tx) = &ctx.queue_wake_inbound {
                    let _ = tx.try_send(QueueWakeInbound { tenant, queue });
                }
            }
            return Ok(());
        }
        FrameType::OpSub | FrameType::OpUnsub | FrameType::OpMsg => {
            ctx.metrics.record_recv(peer_id, frame.frame_type);
            match frame.frame_type {
                FrameType::OpSub => {
                    let op = decode_interest(&frame.payload)?;
                    ctx.remote
                        .lock()
                        .expect("remote")
                        .subscribe(peer_id, op.tenant, &op.pattern);
                }
                FrameType::OpUnsub => {
                    let op = decode_interest(&frame.payload)?;
                    ctx.remote
                        .lock()
                        .expect("remote")
                        .unsubscribe(peer_id, op.tenant, &op.pattern);
                }
                FrameType::OpMsg => {
                    let op = decode_msg(&frame.payload)?;
                    let msg = InboundMeshMsg {
                        tenant: op.tenant,
                        channel: op.channel,
                        frame: bytes::Bytes::from(op.frame),
                    };
                    let _ = ctx.inbound.send(msg).await;
                }
                _ => {}
            }
        }
    }
    Ok(())
}

type PatternKey = (TenantId, String);

#[derive(Default)]
struct LocalInterestDebouncer {
    advertised: HashSet<PatternKey>,
    pending_sub: HashMap<PatternKey, Instant>,
    pending_unsub: HashMap<PatternKey, Instant>,
}

async fn run_interest_debounce(
    cmd_rx: &mut mpsc::UnboundedReceiver<MeshCommand>,
    peers: Arc<tokio::sync::Mutex<HashMap<String, PeerLink>>>,
    ctx: MeshCtx,
) {
    let mut debounce = LocalInterestDebouncer::default();
    let mut tick = tokio::time::interval(Duration::from_millis(25));
    loop {
        tokio::select! {
            cmd = cmd_rx.recv() => {
                let Some(cmd) = cmd else { break };
                match cmd {
                    MeshCommand::LocalSub { tenant, pattern } => {
                        let key = (tenant, pattern);
                        debounce.pending_unsub.remove(&key);
                        if debounce.advertised.contains(&key) {
                            continue;
                        }
                        let at = Instant::now() + INTEREST_DEBOUNCE;
                        debounce.pending_sub.entry(key).or_insert(at);
                    }
                    MeshCommand::LocalUnsub { tenant, pattern } => {
                        let key = (tenant, pattern);
                        debounce.pending_sub.remove(&key);
                        if !debounce.advertised.contains(&key) {
                            continue;
                        }
                        let at = Instant::now() + INTEREST_DEBOUNCE;
                        debounce.pending_unsub.entry(key).or_insert(at);
                    }
                    MeshCommand::OpMsgToPeers { peer, wire } => {
                        let peers_guard = peers.lock().await;
                        if let Some(link) = peers_guard.get(&peer) {
                            ctx.metrics.record_sent(&peer, FrameType::OpMsg);
                            let _ = link.write_tx.try_send(wire);
                        }
                    }
                }
            }
            _ = tick.tick() => {
                let now = Instant::now();
                let due_sub: Vec<_> = debounce
                    .pending_sub
                    .iter()
                    .filter(|(_, at)| **at <= now)
                    .map(|(k, _)| k.clone())
                    .collect();
                for key in due_sub {
                    debounce.pending_sub.remove(&key);
                    debounce.advertised.insert(key.clone());
                    let payload = encode_interest(key.0, &key.1);
                    let frame = MeshFrame::op_sub(payload).encode();
                    fanout_wire(&peers, &ctx.metrics, FrameType::OpSub, &frame).await;
                }
                let due_unsub: Vec<_> = debounce
                    .pending_unsub
                    .iter()
                    .filter(|(_, at)| **at <= now)
                    .map(|(k, _)| k.clone())
                    .collect();
                for key in due_unsub {
                    debounce.pending_unsub.remove(&key);
                    debounce.advertised.remove(&key);
                    let payload = encode_interest(key.0, &key.1);
                    let frame = MeshFrame::op_unsub(payload).encode();
                    fanout_wire(&peers, &ctx.metrics, FrameType::OpUnsub, &frame).await;
                }
            }
        }
    }
}

async fn fanout_wire(
    peers: &Arc<tokio::sync::Mutex<HashMap<String, PeerLink>>>,
    metrics: &Arc<MeshMetrics>,
    kind: FrameType,
    wire: &[u8],
) {
    let guard = peers.lock().await;
    for (id, link) in guard.iter() {
        metrics.record_sent(id, kind);
        let _ = link.write_tx.try_send(wire.to_vec());
    }
}

fn publish_members(
    local_id: &str,
    local: &SwimIdentity,
    foca: &Foca<SwimIdentity, PostcardCodec, impl RngExt, foca::NoCustomBroadcast>,
    out: &ArcSwap<LiveMemberSet>,
) {
    let mut views: Vec<MemberView> = foca.iter_membership_state().map(member_view).collect();
    if !views.iter().any(|m| m.node_id == local_id) {
        views.push(MemberView {
            node_id: local_id.to_string(),
            state: MemberState::Alive,
            swim_addr: Some(local.swim_addr.to_string()),
            mesh_tcp_addr: Some(local.mesh_tcp_addr.to_string()),
        });
    }
    views.sort_by(|a, b| a.node_id.cmp(&b.node_id));
    out.store(Arc::new(LiveMemberSet { members: views }));
}

fn member_view(m: &Member<SwimIdentity>) -> MemberView {
    let id = m.id();
    let state = match m.state() {
        State::Alive => MemberState::Alive,
        State::Suspect => MemberState::Suspect,
        State::Down => MemberState::Down,
    };
    MemberView {
        node_id: id.node_id.clone(),
        state,
        swim_addr: Some(id.swim_addr.to_string()),
        mesh_tcp_addr: Some(id.mesh_tcp_addr.to_string()),
    }
}

async fn launch_scheduler(
    timer_tx: mpsc::Sender<SwimInput>,
) -> mpsc::UnboundedSender<(Instant, Timer<SwimIdentity>)> {
    let (tx, mut receiver) = mpsc::unbounded_channel::<(Instant, Timer<SwimIdentity>)>();
    tokio::spawn(async move {
        let mut queue: TimerQueue = TimerQueue::new();
        loop {
            let now = Instant::now();
            while let Some((_ins, event)) = queue.pop_next(&now) {
                if timer_tx.send(SwimInput::Event(event)).await.is_err() {
                    return;
                }
            }
            if let Some(wake_at) = queue.next_deadline() {
                let sleep_fut = sleep_until(*wake_at);
                let recv_fut = receiver.recv();
                tokio::select! {
                    _ = sleep_fut => continue,
                    maybe = recv_fut => {
                        if let Some((when, event)) = maybe {
                            queue.enqueue(when, event);
                        } else {
                            return;
                        }
                    }
                }
            } else if let Some((when, event)) = receiver.recv().await {
                queue.enqueue(when, event);
            } else {
                return;
            }
        }
    });
    tx
}

struct TimerQueue(BinaryHeap<std::cmp::Reverse<(Instant, Timer<SwimIdentity>)>>);

impl TimerQueue {
    fn new() -> Self {
        Self(BinaryHeap::new())
    }
    fn next_deadline(&self) -> Option<&Instant> {
        self.0
            .peek()
            .map(|std::cmp::Reverse((deadline, _))| deadline)
    }
    fn enqueue(&mut self, deadline: Instant, event: Timer<SwimIdentity>) {
        self.0.push(std::cmp::Reverse((deadline, event)));
    }
    fn pop_next(&mut self, deadline: &Instant) -> Option<(Instant, Timer<SwimIdentity>)> {
        if self
            .0
            .peek()
            .map(|std::cmp::Reverse((when, _))| when <= deadline)
            .unwrap_or(false)
        {
            self.0.pop().map(|std::cmp::Reverse(inner)| inner)
        } else {
            None
        }
    }
}

fn secs_since_epoch() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}
