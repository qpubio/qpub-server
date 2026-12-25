use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use serde_json::{json, Value};
use slab::Slab;

use crate::auth::Permission;
use crate::ephemeral::ratelimit::RateLimiter;
use crate::ephemeral::telemetry::Telemetry;
use crate::id::{TenantId, Ulid, UlidGenerator};
use crate::mesh::bridge::InboundMeshMsg;
use crate::mesh::ops::encode_msg;
use crate::mesh::{MeshCluster, MeshFrame};
use crate::pubsub::conn::{ConnIdx, ConnOut};
use crate::pubsub::sublist::{PatternCountDelta, Sublist};
use crate::raft::meta_sm::{now_rfc3339, MetaStore};

use crate::api::protocol;

const LOGS_CHANNEL: &str = "_logs";

#[derive(Clone, Debug)]
pub struct PublishResult {
    pub message_id: Ulid,
    pub timestamp: String,
    pub payload_count: usize,
}

#[derive(Debug, PartialEq, Eq)]
pub struct RateLimited;

pub struct Session {
    pub tenant: TenantId,
    pub permission: Permission,
    pub alias: String,
    pub connection_id: Ulid,
    pub out: ConnOut,
    pub remote_addr: String,
    pub user_agent: String,
    pub created_at: String,
    pub last_recv_ms: AtomicI64,
    pub last_sent_ms: AtomicI64,
    pub messages_sent: AtomicI64,
    pub messages_recv: AtomicI64,
    pub bytes_sent: AtomicI64,
    pub bytes_recv: AtomicI64,
}

impl Session {
    pub fn touch_recv(&self, nbytes: usize) {
        self.messages_recv.fetch_add(1, Ordering::Relaxed);
        self.bytes_recv.fetch_add(nbytes as i64, Ordering::Relaxed);
        self.last_recv_ms.store(now_ms(), Ordering::Relaxed);
    }

    pub fn touch_sent(&self, nbytes: usize) {
        self.messages_sent.fetch_add(1, Ordering::Relaxed);
        self.bytes_sent.fetch_add(nbytes as i64, Ordering::Relaxed);
        self.last_sent_ms.store(now_ms(), Ordering::Relaxed);
    }
}

pub struct Hub {
    sublist: Sublist,
    conns: Mutex<Slab<Arc<Session>>>,
    ids: Mutex<UlidGenerator>,
    telemetry: Arc<Telemetry>,
    limiter: Arc<RateLimiter>,
    meta: MetaStore,
    mesh: Option<MeshCluster>,
}

impl Hub {
    pub fn new(
        telemetry: Arc<Telemetry>,
        limiter: Arc<RateLimiter>,
        meta: MetaStore,
        mesh: Option<MeshCluster>,
    ) -> Self {
        Self {
            sublist: Sublist::new(),
            conns: Mutex::new(Slab::new()),
            ids: Mutex::new(UlidGenerator::new()),
            telemetry,
            limiter,
            meta,
            mesh,
        }
    }

    pub fn register(&self, session: Arc<Session>) -> ConnIdx {
        let tenant = session.tenant;
        let idx = self.conns.lock().expect("conns").insert(session);
        self.telemetry.add_conn(tenant, 1);
        ConnIdx(idx as u32)
    }

    pub fn next_id(&self) -> Ulid {
        self.ids.lock().expect("ids").generate()
    }

    pub fn detach(&self, idx: ConnIdx) {
        let mut conns = self.conns.lock().expect("conns");
        let session = if conns.contains(idx.0 as usize) {
            Some(conns.remove(idx.0 as usize))
        } else {
            None
        };
        drop(conns);
        if let Some(session) = session {
            let deltas = self.sublist.remove_conn(session.tenant, idx);
            for (pattern, delta) in deltas {
                self.notify_pattern_delta(session.tenant, &pattern, delta);
            }
            self.refresh_live(session.tenant);
            self.telemetry.add_conn(session.tenant, -1);
            session.out.disconnect();
        }
    }

    pub fn handle_text(&self, idx: ConnIdx, text: &str) {
        if let Some(session) = self.session(idx) {
            session.touch_recv(text.len());
        }
        let value: Value = match serde_json::from_str(text) {
            Ok(value) => value,
            Err(_) => {
                self.send(
                    idx,
                    protocol::error(protocol::ERR_INVALID_MESSAGE, "Invalid message format", 400),
                );
                return;
            }
        };
        let Some(action) = action_of(&value) else {
            self.send(
                idx,
                protocol::error(protocol::ERR_INVALID_MESSAGE, "Invalid message format", 400),
            );
            return;
        };
        match action {
            4 => self.on_subscribe(idx, &value),
            6 => self.on_unsubscribe(idx, &value),
            8 => self.on_publish(idx, &value, text.len()),
            12 => self.on_ping(idx, &value),
            13 => {}
            other => self.send(
                idx,
                protocol::error(
                    protocol::ERR_INVALID_ACTION,
                    &format!("Unsupported action: {other}"),
                    400,
                ),
            ),
        }
    }

    fn on_subscribe(&self, idx: ConnIdx, value: &Value) {
        let Some(channel) = value.get("channel").and_then(|c| c.as_str()) else {
            self.send(
                idx,
                protocol::error(
                    protocol::ERR_INVALID_MESSAGE,
                    "Invalid subscribe message format",
                    400,
                ),
            );
            return;
        };
        let Some(session) = self.session(idx) else {
            return;
        };
        if !session.permission.allows_subscribe(channel) {
            self.send(
                idx,
                protocol::error(
                    protocol::ERR_FORBIDDEN,
                    &format!("Permission denied to subscribe to channel: {channel}"),
                    403,
                ),
            );
            return;
        }
        let (sub_id, created, delta) = self.sublist.subscribe_new(session.tenant, idx, channel);
        if let Some(delta) = delta {
            self.notify_pattern_delta(session.tenant, channel, delta);
        }
        if created {
            self.refresh_live(session.tenant);
        }
        let _ = session
            .out
            .enqueue(protocol::subscribed(channel, sub_id.as_str()));
        if created && channel != LOGS_CHANNEL {
            self.emit_log(session.tenant, "subscription.created", channel);
        }
    }

    fn on_unsubscribe(&self, idx: ConnIdx, value: &Value) {
        let Some(channel) = value.get("channel").and_then(|c| c.as_str()) else {
            self.send(
                idx,
                protocol::error(
                    protocol::ERR_INVALID_MESSAGE,
                    "Invalid unsubscribe message format",
                    400,
                ),
            );
            return;
        };
        let Some(session) = self.session(idx) else {
            return;
        };
        match self.sublist.unsubscribe(session.tenant, idx, channel) {
            (Some(sub_id), delta) => {
                if let Some(d) = delta {
                    self.notify_pattern_delta(session.tenant, channel, d);
                }
                self.refresh_live(session.tenant);
                let _ = session
                    .out
                    .enqueue(protocol::unsubscribed(channel, sub_id.as_str()));
            }
            (None, _) => self.send(
                idx,
                protocol::error(
                    protocol::ERR_SUBSCRIPTION_CLOSED,
                    "No active subscription",
                    404,
                ),
            ),
        }
    }

    fn on_publish(&self, idx: ConnIdx, value: &Value, inbound_bytes: usize) {
        let Some(channel) = value.get("channel").and_then(|c| c.as_str()) else {
            self.send(
                idx,
                protocol::error(
                    protocol::ERR_INVALID_MESSAGE,
                    "Invalid publish message format",
                    400,
                ),
            );
            return;
        };
        let Some(session) = self.session(idx) else {
            return;
        };
        if !session.permission.allows_publish(channel) {
            self.send(
                idx,
                protocol::error(
                    protocol::ERR_FORBIDDEN,
                    &format!("Permission denied to publish to channel: {channel}"),
                    403,
                ),
            );
            return;
        }
        let messages = value
            .get("messages")
            .cloned()
            .unwrap_or(Value::Array(Vec::new()));
        match self.fanout_publish(
            session.tenant,
            channel,
            &messages,
            inbound_bytes,
            false,
            false,
        ) {
            Ok(result) => {
                let ack = protocol::data(
                    9,
                    result.message_id.as_str(),
                    &result.timestamp,
                    channel,
                    &messages,
                );
                let _ = session.out.enqueue(ack);
            }
            Err(RateLimited) => self.send(
                idx,
                protocol::error(
                    protocol::ERR_RATE_LIMITED,
                    "inbound rate limit exceeded",
                    429,
                ),
            ),
        }
    }

    pub fn deliver_from_mesh(&self, msg: InboundMeshMsg) {
        let tenant = msg.tenant;
        let channel = msg.channel;
        let broadcast = msg.frame;
        let targets = self.sublist.matches(tenant, &channel);
        let subscribers = {
            let conns = self.conns.lock().expect("conns");
            targets
                .into_iter()
                .filter_map(|target| conns.get(target.0 as usize).cloned())
                .collect::<Vec<_>>()
        };
        let frame_bytes = broadcast.len() as i64;
        for subscriber in subscribers {
            if !self.allow_outbound(tenant) {
                self.telemetry.record_drop(tenant);
                continue;
            }
            match subscriber.out.enqueue(broadcast.clone()) {
                Ok(()) => {
                    self.telemetry.record_delivery(tenant, frame_bytes);
                }
                Err(_) => {
                    self.telemetry.record_drop(tenant);
                }
            }
        }
    }

    pub fn fanout_publish(
        &self,
        tenant: TenantId,
        channel: &str,
        messages: &Value,
        inbound_bytes: usize,
        skip_telemetry: bool,
        from_mesh: bool,
    ) -> Result<PublishResult, RateLimited> {
        if !skip_telemetry && !self.allow_inbound(tenant) {
            return Err(RateLimited);
        }
        let id = self.ids.lock().expect("ids").generate();
        let timestamp = now_rfc3339();
        let payload_count = messages.as_array().map(|a| a.len()).unwrap_or(0);
        let broadcast = protocol::data(10, id.as_str(), &timestamp, channel, messages);
        let targets = self.sublist.matches(tenant, channel);
        let subscribers = {
            let conns = self.conns.lock().expect("conns");
            targets
                .into_iter()
                .filter_map(|target| conns.get(target.0 as usize).cloned())
                .collect::<Vec<_>>()
        };
        if !skip_telemetry {
            self.telemetry.record_publish(tenant, inbound_bytes as i64);
        }
        let frame_bytes = broadcast.len() as i64;
        for subscriber in subscribers {
            if !self.allow_outbound(tenant) {
                if !skip_telemetry {
                    self.telemetry.record_drop(tenant);
                }
                continue;
            }
            match subscriber.out.enqueue(broadcast.clone()) {
                Ok(()) => {
                    if !skip_telemetry {
                        self.telemetry.record_delivery(tenant, frame_bytes);
                    }
                }
                Err(_) => {
                    if !skip_telemetry {
                        self.telemetry.record_drop(tenant);
                    }
                }
            }
        }
        if !from_mesh {
            if let Some(mesh) = self.mesh.as_ref() {
                let peers = mesh.peers_for_channel(tenant, channel);
                let payload = encode_msg(tenant, channel, broadcast.as_ref());
                let wire = MeshFrame::op_msg(payload).encode();
                mesh.send_msg_to_peers(peers, wire);
            }
        }
        Ok(PublishResult {
            message_id: id,
            timestamp,
            payload_count,
        })
    }

    fn emit_log(&self, tenant: TenantId, event: &str, channel: &str) {
        let messages = json!([{
            "event": event,
            "data": { "channel": channel },
        }]);
        let _ = self.fanout_publish(tenant, LOGS_CHANNEL, &messages, 0, true, false);
    }

    fn allow_inbound(&self, tenant: TenantId) -> bool {
        self.limiter
            .allow_inbound(tenant, self.inbound_limit(tenant))
    }

    fn allow_outbound(&self, tenant: TenantId) -> bool {
        self.limiter
            .allow_outbound(tenant, self.outbound_limit(tenant))
    }

    fn inbound_limit(&self, tenant: TenantId) -> i64 {
        self.meta
            .load()
            .limits(tenant)
            .map(|l| l.inbound_per_second)
            .unwrap_or(-1)
    }

    fn outbound_limit(&self, tenant: TenantId) -> i64 {
        self.meta
            .load()
            .limits(tenant)
            .map(|l| l.outbound_per_second)
            .unwrap_or(-1)
    }

    fn notify_pattern_delta(&self, tenant: TenantId, pattern: &str, delta: PatternCountDelta) {
        let Some(mesh) = self.mesh.as_ref() else {
            return;
        };
        match delta {
            PatternCountDelta::Gained => mesh.on_local_sub(tenant, pattern),
            PatternCountDelta::Lost => mesh.on_local_unsub(tenant, pattern),
        }
    }

    fn refresh_live(&self, tenant: TenantId) {
        let (chan, sub) = self.sublist.live_counts(tenant);
        self.telemetry.set_live(tenant, chan, sub);
    }

    pub fn list_connections(&self, tenant: TenantId) -> Vec<Arc<Session>> {
        let conns = self.conns.lock().expect("conns");
        let mut out: Vec<_> = conns
            .iter()
            .filter_map(|(_, session)| {
                if session.tenant == tenant {
                    Some(Arc::clone(session))
                } else {
                    None
                }
            })
            .collect();
        out.sort_by(|a, b| a.connection_id.as_str().cmp(b.connection_id.as_str()));
        out
    }

    pub fn list_channels(&self, tenant: TenantId) -> Vec<(String, i64)> {
        self.sublist.list_channels(tenant)
    }

    pub fn touch_sent(&self, idx: ConnIdx, nbytes: usize) {
        if let Some(session) = self.session(idx) {
            session.touch_sent(nbytes);
        }
    }

    fn on_ping(&self, idx: ConnIdx, value: &Value) {
        let id = value.get("id").and_then(|v| v.as_i64()).unwrap_or(0);
        self.send(idx, protocol::pong(id));
    }

    fn send(&self, idx: ConnIdx, frame: Bytes) {
        if let Some(session) = self.session(idx) {
            let _ = session.out.enqueue(frame);
        }
    }

    fn session(&self, idx: ConnIdx) -> Option<Arc<Session>> {
        self.conns
            .lock()
            .expect("conns")
            .get(idx.0 as usize)
            .cloned()
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub fn ms_rfc3339(ms: i64) -> String {
    use time::format_description::well_known::Rfc3339;
    use time::OffsetDateTime;
    if ms <= 0 {
        return now_rfc3339();
    }
    let secs = ms / 1000;
    let nanos = ((ms % 1000) * 1_000_000) as i32;
    let dt = OffsetDateTime::from_unix_timestamp(secs).unwrap_or(OffsetDateTime::UNIX_EPOCH)
        + time::Duration::nanoseconds(i64::from(nanos));
    dt.format(&Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".into())
}

fn action_of(value: &Value) -> Option<i64> {
    match value.get("action") {
        None => Some(0),
        Some(action) => action.as_i64(),
    }
}
