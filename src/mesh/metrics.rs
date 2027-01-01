//! Mesh frame counters (by peer and frame type).

use std::collections::HashMap;
use std::sync::Mutex;

use super::transport::FrameType;

#[derive(Default)]
pub struct MeshMetrics {
    sent: Mutex<HashMap<String, HashMap<u8, u64>>>,
    received: Mutex<HashMap<String, HashMap<u8, u64>>>,
}

impl MeshMetrics {
    pub fn record_sent(&self, peer: &str, kind: FrameType) {
        let mut g = self.sent.lock().expect("mesh metrics sent");
        *g.entry(peer.to_string())
            .or_default()
            .entry(kind as u8)
            .or_insert(0) += 1;
    }

    pub fn record_recv(&self, peer: &str, kind: FrameType) {
        let mut g = self.received.lock().expect("mesh metrics recv");
        *g.entry(peer.to_string())
            .or_default()
            .entry(kind as u8)
            .or_insert(0) += 1;
    }

    pub fn snapshot(&self) -> serde_json::Value {
        fn map_inner(
            outer: &HashMap<String, HashMap<u8, u64>>,
        ) -> HashMap<String, HashMap<String, u64>> {
            let mut out = HashMap::new();
            for (peer, counts) in outer {
                let mut named = HashMap::new();
                for (ty, n) in counts {
                    named.insert(frame_type_name(*ty).to_string(), *n);
                }
                out.insert(peer.clone(), named);
            }
            out
        }
        let sent = self.sent.lock().expect("mesh metrics sent");
        let received = self.received.lock().expect("mesh metrics recv");
        serde_json::json!({
            "frames_sent_by_peer": map_inner(&sent),
            "frames_received_by_peer": map_inner(&received),
        })
    }
}

fn frame_type_name(ty: u8) -> &'static str {
    match ty {
        1 => "ping",
        2 => "pong",
        3 => "heartbeat",
        4 => "op_sub",
        5 => "op_unsub",
        6 => "op_msg",
        7 => "op_raft_rpc",
        8 => "op_queue_rpc",
        9 => "op_queue_wake",
        _ => "unknown",
    }
}
