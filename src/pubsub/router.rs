//! Fan-out. The sublist lock is not held while a connection queue is touched.

use std::sync::{Arc, Mutex};

use bytes::Bytes;
use serde_json::Value;
use slab::Slab;

use crate::auth::Permission;
use crate::ephemeral::telemetry::Telemetry;
use crate::id::{ProjectId, Ulid, UlidGenerator};
use crate::pubsub::conn::{ConnIdx, ConnOut};
use crate::pubsub::sublist::Sublist;
use crate::raft::meta_sm::now_rfc3339;

use crate::api::protocol;

#[derive(Clone, Debug)]
pub struct PublishResult {
    pub message_id: Ulid,
    pub timestamp: String,
    pub payload_count: usize,
}

pub struct Session {
    pub project: ProjectId,
    pub permission: Permission,
    pub alias: String,
    pub connection_id: Ulid,
    pub out: ConnOut,
}

pub struct Hub {
    sublist: Sublist,
    conns: Mutex<Slab<Arc<Session>>>,
    ids: Mutex<UlidGenerator>,
    telemetry: Arc<Telemetry>,
}

impl Hub {
    pub fn new(telemetry: Arc<Telemetry>) -> Self {
        Self {
            sublist: Sublist::new(),
            conns: Mutex::new(Slab::new()),
            ids: Mutex::new(UlidGenerator::new()),
            telemetry,
        }
    }

    pub fn register(&self, session: Arc<Session>) -> ConnIdx {
        let idx = self.conns.lock().expect("conns").insert(session);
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
            self.sublist.remove_conn(session.project, idx);
            session.out.disconnect();
        }
    }

    /// Handles one text frame to completion before the caller reads the next.
    pub fn handle_text(&self, idx: ConnIdx, text: &str) {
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
        let sub_id = self.sublist.subscribe(session.project, idx, channel);
        let _ = session
            .out
            .enqueue(protocol::subscribed(channel, sub_id.as_str()));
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
        match self.sublist.unsubscribe(session.project, idx, channel) {
            Some(sub_id) => {
                let _ = session
                    .out
                    .enqueue(protocol::unsubscribed(channel, sub_id.as_str()));
            }
            None => self.send(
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
        let result = self.fanout_publish(session.project, channel, &messages, inbound_bytes);
        let ack = protocol::data(
            9,
            result.message_id.as_str(),
            &result.timestamp,
            channel,
            &messages,
        );
        let _ = session.out.enqueue(ack);
    }

    pub fn fanout_publish(
        &self,
        project: ProjectId,
        channel: &str,
        messages: &Value,
        inbound_bytes: usize,
    ) -> PublishResult {
        let id = self.ids.lock().expect("ids").generate();
        let timestamp = now_rfc3339();
        let payload_count = messages.as_array().map(|a| a.len()).unwrap_or(0);
        let broadcast = protocol::data(10, id.as_str(), &timestamp, channel, messages);
        let targets = self.sublist.matches(project, channel);
        let subscribers = {
            let conns = self.conns.lock().expect("conns");
            targets
                .into_iter()
                .filter_map(|target| conns.get(target.0 as usize).cloned())
                .collect::<Vec<_>>()
        };
        self.telemetry.record_publish(project, inbound_bytes as i64);
        let frame_bytes = broadcast.len() as i64;
        for subscriber in subscribers {
            match subscriber.out.enqueue(broadcast.clone()) {
                Ok(()) => self.telemetry.record_delivery(project, frame_bytes),
                Err(_) => self.telemetry.record_drop(project),
            }
        }
        PublishResult {
            message_id: id,
            timestamp,
            payload_count,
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

impl Default for Hub {
    fn default() -> Self {
        Self::new(Arc::new(Telemetry::new()))
    }
}

fn action_of(value: &Value) -> Option<i64> {
    match value.get("action") {
        None => Some(0),
        Some(action) => action.as_i64(),
    }
}
