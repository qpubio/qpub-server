//! WebSocket JSON frames. Numbers match `internal/domain/messaging/protocol`.

use bytes::Bytes;
use serde_json::{json, Value};

pub const ERR_INVALID_MESSAGE: i64 = 40001;
pub const ERR_INVALID_ACTION: i64 = 40002;
pub const ERR_FORBIDDEN: i64 = 40300;
pub const ERR_SUBSCRIPTION_CLOSED: i64 = 40401;
pub const ERR_RATE_LIMITED: i64 = 42900;

pub fn connected(connection_id: &str, alias: &str) -> Bytes {
    frame(json!({
        "action": 1,
        "connection_id": connection_id,
        "connection_details": {
            "alias": alias,
            "client_id": "",
            "server_id": "",
        },
    }))
}

pub fn subscribed(channel: &str, subscription_id: &str) -> Bytes {
    frame(json!({
        "action": 5,
        "channel": channel,
        "subscription_id": subscription_id,
    }))
}

pub fn unsubscribed(channel: &str, subscription_id: &str) -> Bytes {
    frame(json!({
        "action": 7,
        "channel": channel,
        "subscription_id": subscription_id,
    }))
}

pub fn data(action: i64, id: &str, timestamp: &str, channel: &str, messages: &Value) -> Bytes {
    frame(json!({
        "action": action,
        "id": id,
        "timestamp": timestamp,
        "channel": channel,
        "messages": messages,
    }))
}

pub fn pong(id: i64) -> Bytes {
    frame(json!({"action": 13, "id": id}))
}

pub fn error(code: i64, message: &str, status_code: i64) -> Bytes {
    frame(json!({
        "action": 11,
        "error": {
            "code": code,
            "href": format!("https://qpb.li/err{code}"),
            "message": message,
            "status_code": status_code,
        },
    }))
}

fn frame(value: Value) -> Bytes {
    Bytes::from(serde_json::to_vec(&value).expect("frame"))
}
