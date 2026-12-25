//! WebSocket probe. Frames on one socket are handled in arrival order.

use std::net::SocketAddr;
use std::sync::atomic::AtomicI64;
use std::sync::Arc;

use axum::extract::ws::{Message, Utf8Bytes, WebSocket, WebSocketUpgrade};
use axum::extract::{ConnectInfo, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Json;
use axum::Router;
use serde::Deserialize;
use serde_json::json;
use tokio::sync::mpsc::error::TryRecvError;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::watch;

use crate::api::protocol;
use crate::auth::{self, token, Permission};
use crate::id::{self, TenantId};
use crate::pubsub::{ConnIdx, ConnOut, Outbound, Session};

use super::{health, AppState};

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/v1", get(v1))
        .with_state(state)
}

#[derive(Deserialize)]
struct WsQuery {
    api_key: Option<String>,
    access_token: Option<String>,
    alias: Option<String>,
}

struct Authed {
    tenant: TenantId,
    permission: Permission,
    alias: String,
}

async fn v1(
    State(app): State<AppState>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Query(query): Query<WsQuery>,
    ws: WebSocketUpgrade,
) -> Response {
    let user_agent = headers
        .get(header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    match authenticate(&app, &headers, &query) {
        Ok(authed) => ws
            .on_upgrade(move |socket| handle(socket, app, authed, addr.to_string(), user_agent))
            .into_response(),
        Err(response) => response,
    }
}

fn authenticate(app: &AppState, headers: &HeaderMap, query: &WsQuery) -> Result<Authed, Response> {
    if let Some(hdr) = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .filter(|value| value.starts_with("Basic "))
    {
        let parts = auth::parse_basic_authorization(hdr).map_err(|_| unauthorized())?;
        return resolve_api_key(app, &parts, query.alias.clone());
    }
    if let Some(key) = query.api_key.as_deref() {
        let parts = auth::parse_api_key_query(key).map_err(|_| unauthorized())?;
        return resolve_api_key(app, &parts, query.alias.clone());
    }
    let token_str = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(token::bearer_from_header)
        .map(str::to_string)
        .or_else(|| {
            query
                .access_token
                .as_deref()
                .map(token::query_unescape_token)
        });
    if let Some(token_str) = token_str {
        let meta = app.meta.load();
        let (key, verified) = token::authenticate_api_key_token(
            &app.cfg.token,
            &meta,
            &token_str,
            app.cfg.hash_length,
        )
        .map_err(|_| unauthorized())?;
        let permission =
            token::effective_permission(&key, &verified).map_err(|_| unauthorized())?;
        let alias = if verified.alias.is_empty() {
            query.alias.clone().unwrap_or_default()
        } else {
            verified.alias
        };
        return Ok(Authed {
            tenant: key.tenant,
            permission,
            alias,
        });
    }
    Err(unauthorized())
}

fn resolve_api_key(
    app: &AppState,
    parts: &auth::ApiKeyParts,
    alias: Option<String>,
) -> Result<Authed, Response> {
    let internal =
        id::parse_hash_id(&parts.public_id, app.cfg.hash_length).map_err(|_| unauthorized())?;
    let meta = app.meta.load();
    let Some(key) = meta.key(internal) else {
        return Err(unauthorized());
    };
    if key.secret != parts.secret
        || key.internal_id != internal
        || key.status != crate::raft::meta_sm::KeyStatus::Active
    {
        return Err(unauthorized());
    }
    Ok(Authed {
        tenant: key.tenant,
        permission: key.permission.clone(),
        alias: alias.unwrap_or_default(),
    })
}

fn unauthorized() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(json!({"code": "UNAUTHORIZED", "message": "Invalid or missing API key"})),
    )
        .into_response()
}

async fn handle(
    socket: WebSocket,
    app: AppState,
    authed: Authed,
    remote_addr: String,
    user_agent: String,
) {
    let out = ConnOut::new();
    let now = crate::raft::meta_sm::now_rfc3339();
    let session = Arc::new(Session {
        tenant: authed.tenant,
        permission: authed.permission,
        alias: authed.alias,
        connection_id: app.hub.next_id(),
        out: out.clone(),
        remote_addr,
        user_agent,
        created_at: now,
        last_recv_ms: AtomicI64::new(0),
        last_sent_ms: AtomicI64::new(0),
        messages_sent: AtomicI64::new(0),
        messages_recv: AtomicI64::new(0),
        bytes_sent: AtomicI64::new(0),
        bytes_recv: AtomicI64::new(0),
    });
    let idx = app.hub.register(session.clone());
    let Some(rx) = out.take_receiver() else {
        return;
    };
    let _ = out.enqueue(protocol::connected(
        session.connection_id.as_str(),
        &session.alias,
    ));
    // One task owns the socket, so a write cannot lose its waker to a concurrent read.
    let loop_out = out.clone();
    let loop_app = app.clone();
    let join =
        tokio::spawn(async move { connection_loop(socket, loop_app, idx, loop_out, rx).await });
    out.set_abort(join.abort_handle());
    let _ = join.await;
    app.hub.detach(idx);
}

async fn connection_loop(
    mut socket: WebSocket,
    app: AppState,
    idx: ConnIdx,
    out: ConnOut,
    mut rx: UnboundedReceiver<Outbound>,
) {
    let mut closed = out.closed_rx();
    loop {
        if out.is_disconnected() {
            break;
        }
        // Coalesce: write every frame already queued before reading the next one.
        match rx.try_recv() {
            Ok(item) => {
                let nbytes = outbound_text_len(&item);
                if !send_outbound(&mut socket, &out, item).await {
                    out.disconnect();
                    break;
                }
                if let Some(n) = nbytes {
                    app.hub.touch_sent(idx, n);
                }
                continue;
            }
            Err(TryRecvError::Disconnected) => break,
            Err(TryRecvError::Empty) => {}
        }
        enum Event {
            Closed,
            In(Option<Result<Message, axum::Error>>),
            Out(Option<Outbound>),
        }
        let event = tokio::select! {
            biased;
            changed = closed.wait_for(|closed| *closed) => {
                let _ = changed;
                Event::Closed
            }
            incoming = socket.recv() => Event::In(incoming),
            item = rx.recv() => Event::Out(item),
        };
        match event {
            Event::Closed => break,
            Event::Out(None) => break,
            Event::Out(Some(item)) => {
                let nbytes = outbound_text_len(&item);
                if !send_outbound(&mut socket, &out, item).await {
                    out.disconnect();
                    break;
                }
                if let Some(n) = nbytes {
                    app.hub.touch_sent(idx, n);
                }
            }
            Event::In(Some(Ok(Message::Text(text)))) => {
                app.hub.handle_text(idx, text.as_str());
                // Subscribers write this frame before the next one is applied.
                tokio::task::yield_now().await;
            }
            Event::In(Some(Ok(Message::Ping(payload)))) => out.enqueue_pong(payload.to_vec()),
            Event::In(Some(Ok(Message::Close(_)))) | Event::In(Some(Err(_))) | Event::In(None) => {
                break
            }
            Event::In(Some(Ok(_))) => {}
        }
    }
}

fn outbound_text_len(item: &Outbound) -> Option<usize> {
    match item {
        Outbound::Text(bytes) => Some(bytes.len()),
        Outbound::Pong(_) => None,
    }
}

async fn send_outbound(socket: &mut WebSocket, out: &ConnOut, item: Outbound) -> bool {
    let message = match item {
        Outbound::Text(bytes) => {
            let nbytes = bytes.len();
            let Ok(text) = Utf8Bytes::try_from(bytes) else {
                out.ack_written(nbytes);
                return true;
            };
            (Message::Text(text), Some(nbytes))
        }
        Outbound::Pong(payload) => (Message::Pong(payload.into()), None),
    };
    let sent = tokio::select! {
        biased;
        () = until_closed(out.closed_rx()) => false,
        result = socket.send(message.0) => result.is_ok(),
    };
    if sent {
        if let Some(nbytes) = message.1 {
            out.ack_written(nbytes);
        }
    }
    sent
}

async fn until_closed(mut closed: watch::Receiver<bool>) {
    while !*closed.borrow() {
        if closed.changed().await.is_err() {
            return;
        }
    }
}
