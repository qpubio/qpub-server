//! SWIM membership (`foca`) on a dedicated thread — UDP :8152 by default.

use std::collections::{BinaryHeap, HashMap};
use std::net::SocketAddr;
use std::num::NonZeroU32;
use std::sync::Arc;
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

use super::tls::MeshTls;
use super::transport::{FrameDecoder, FrameType, MeshFrame};
use super::types::{LiveMemberSet, MemberState, MemberView, SeedSpec};
use super::MeshHandle;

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

pub fn spawn(cfg: MeshRuntimeConfig, tls: Arc<MeshTls>) -> MeshHandle {
    let members = Arc::new(ArcSwap::from_pointee(LiveMemberSet::default()));
    let members_thread = Arc::clone(&members);
    let seeds = cfg.seeds.clone();
    std::thread::Builder::new()
        .name(format!("mesh-{}", cfg.node_id))
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("mesh runtime");
            if let Err(err) = rt.block_on(run_mesh(cfg, tls, members_thread, seeds)) {
                eprintln!("mesh thread: {err}");
            }
        })
        .expect("spawn mesh thread");
    MeshHandle { members }
}

async fn run_mesh(
    cfg: MeshRuntimeConfig,
    tls: Arc<MeshTls>,
    members: Arc<ArcSwap<LiveMemberSet>>,
    seeds: Vec<SeedSpec>,
) -> Result<(), Box<dyn std::error::Error>> {
    let identity = SwimIdentity::new(&cfg);
    let swim_bind = SocketAddr::from((cfg.bind_ip, cfg.port_mesh_udp));
    let tcp_bind = SocketAddr::from((cfg.bind_ip, cfg.port_mesh_tcp));

    let rng: StdRng = rand::make_rng();
    let mut foca_cfg = Config::new_lan(NonZeroU32::new(3).unwrap());
    // Local clusters should mark failed peers down within ~2s (P9 live gate).
    foca_cfg.probe_period = Duration::from_millis(500);
    foca_cfg.probe_rtt = Duration::from_millis(150);
    foca_cfg.suspect_to_down_after = Duration::from_millis(600);
    let buf_len = foca_cfg.max_packet_size.get();
    let mut recv_buf = vec![0u8; buf_len];

    let mut foca = Foca::new(identity.clone(), foca_cfg, rng, PostcardCodec);
    let socket = Arc::new(UdpSocket::bind(swim_bind).await?);
    eprintln!(
        "mesh swim bind={swim_bind} tcp_bind={tcp_bind} node_id={}",
        cfg.node_id
    );

    let (tx_send, mut rx_send) = mpsc::channel::<(SocketAddr, Bytes)>(256);
    let write_sock = Arc::clone(&socket);
    tokio::spawn(async move {
        while let Some((dst, data)) = rx_send.recv().await {
            let _ = write_sock.send_to(&data, dst).await;
        }
    });

    let (tx_foca, mut rx_foca) = mpsc::channel(256);
    let scheduler = launch_scheduler(tx_foca.clone()).await;

    let tcp_peers: Arc<tokio::sync::Mutex<HashMap<String, PeerLink>>> =
        Arc::new(tokio::sync::Mutex::new(HashMap::new()));
    let tcp_peers_foca = Arc::clone(&tcp_peers);
    let tls_accept = tls.server_acceptor();
    let tls_connect = TlsConnector::from(Arc::clone(&tls.client));
    let local_node_id = cfg.node_id.clone();

    tokio::spawn(async move {
        let listener = TcpListener::bind(tcp_bind)
            .await
            .expect("mesh tcp bind");
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                continue;
            };
            let acceptor = tls_accept.clone();
            let local_id = local_node_id.clone();
            tokio::spawn(async move {
                let Ok(mut tls_stream) = acceptor.accept(stream).await else {
                    return;
                };
                if let Err(err) = serve_inbound(&mut tls_stream, &local_id).await {
                    eprintln!("mesh inbound: {err}");
                }
            });
        }
    });

    let mut runtime = AccumulatingRuntime::new();
    let self_id = cfg.node_id.clone();
    let local_identity = identity.clone();
    let members_foca = Arc::clone(&members);
    tokio::spawn(async move {
        publish_members(&self_id, &local_identity, &foca, &members_foca);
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
                            let peers = Arc::clone(&tcp_peers_foca);
                            let connector = tls_connect.clone();
                            let peer = id.clone();
                            tokio::spawn(async move {
                                connect_peer(peer, connector, peers).await;
                            });
                        }
                    }
                    OwnedNotification::MemberDown(id) => {
                        membership_changed = true;
                        let mut peers = tcp_peers_foca.lock().await;
                        peers.remove(&id.node_id);
                    }
                    _ => {}
                }
            }
            if membership_changed {
                publish_members(&self_id, &local_identity, &foca, &members_foca);
            }
        }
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

    for seed in seeds {
        let dst = SwimIdentity::from_seed(&seed);
        let _ = tx_foca.send(SwimInput::Announce(dst)).await;
    }

    let mut databuf = BytesMut::new();
    loop {
        let (len, _) = socket.recv_from(&mut recv_buf).await?;
        databuf.put_slice(&recv_buf[..len]);
        let _ = tx_foca.send(SwimInput::Data(databuf.split().freeze())).await;
    }
}

struct PeerLink {
    write_tx: mpsc::Sender<Vec<u8>>,
}

async fn connect_peer(
    peer: SwimIdentity,
    connector: TlsConnector,
    peers: Arc<tokio::sync::Mutex<HashMap<String, PeerLink>>>,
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
    let (write_tx, write_rx) = mpsc::channel::<Vec<u8>>(32);
    peers
        .lock()
        .await
        .insert(
            node_id.clone(),
            PeerLink {
                write_tx: write_tx.clone(),
            },
        );

    let _ = write_tx.try_send(MeshFrame::ping().encode());
    tokio::spawn(peer_writer(write_half, write_rx));
    tokio::spawn(peer_reader(read_half, node_id));
}

async fn peer_writer(
    mut writer: tokio::io::WriteHalf<tokio_rustls::client::TlsStream<TcpStream>>,
    mut write_rx: mpsc::Receiver<Vec<u8>>,
) {
    while let Some(bytes) = write_rx.recv().await {
        if writer.write_all(&bytes).await.is_err() {
            break;
        }
    }
}

async fn peer_reader(
    mut reader: tokio::io::ReadHalf<tokio_rustls::client::TlsStream<TcpStream>>,
    _node_id: String,
) {
    let mut dec = FrameDecoder::default();
    let mut read_buf = [0u8; 4096];
    loop {
        match reader.read(&mut read_buf).await {
            Ok(0) => break,
            Ok(n) => {
                dec.push(&read_buf[..n]);
                while let Ok(Some(frame)) = dec.next_frame() {
                    let _ = frame;
                }
            }
            Err(_) => break,
        }
    }
}

async fn serve_inbound(
    tls: &mut tokio_rustls::server::TlsStream<TcpStream>,
    local_node_id: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut dec = FrameDecoder::default();
    let mut read_buf = [0u8; 4096];
    loop {
        let n = tls.read(&mut read_buf).await?;
        if n == 0 {
            break;
        }
        dec.push(&read_buf[..n]);
        while let Some(frame) = dec.next_frame()? {
            match frame.frame_type {
                FrameType::Ping => {
                    tls.write_all(&MeshFrame::pong().encode()).await?;
                }
                FrameType::Heartbeat => {
                    let _ = frame;
                }
                FrameType::Pong => {}
            }
        }
        let _ = local_node_id;
    }
    Ok(())
}

fn publish_members(
    local_id: &str,
    local: &SwimIdentity,
    foca: &Foca<SwimIdentity, PostcardCodec, impl RngExt, foca::NoCustomBroadcast>,
    out: &ArcSwap<LiveMemberSet>,
) {
    let mut views: Vec<MemberView> = foca
        .iter_membership_state()
        .map(member_view)
        .collect();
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
        self.0.peek().map(|std::cmp::Reverse((deadline, _))| deadline)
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
