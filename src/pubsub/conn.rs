//! One connection owns its outbound queue. The queue is not the sublist lock.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};
use tokio::sync::watch;
use tokio::task::AbortHandle;

pub const MAX_PENDING_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_PENDING_MSGS: usize = 65536;

/// Index into the connection slab. Not a project id.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ConnIdx(pub u32);

#[derive(Debug, PartialEq, Eq)]
pub enum EnqueueError {
    Disconnected,
    PendingBytes,
    PendingMsgs,
}

pub enum Outbound {
    Text(Bytes),
    Pong(Vec<u8>),
}

struct Pending {
    bytes: usize,
    msgs: usize,
}

struct Shared {
    tx: Mutex<Option<UnboundedSender<Outbound>>>,
    pending: Mutex<Pending>,
    closed: AtomicBool,
    abort: Mutex<Option<AbortHandle>>,
    closed_tx: watch::Sender<bool>,
}

/// Outbound queue for one socket. `enqueue` is the path the byte cap uses.
#[derive(Clone)]
pub struct ConnOut {
    shared: Arc<Shared>,
    rx: Arc<Mutex<Option<UnboundedReceiver<Outbound>>>>,
    closed_rx: watch::Receiver<bool>,
}

impl ConnOut {
    pub fn new() -> Self {
        let (tx, rx) = unbounded_channel();
        let (closed_tx, closed_rx) = watch::channel(false);
        Self {
            shared: Arc::new(Shared {
                tx: Mutex::new(Some(tx)),
                pending: Mutex::new(Pending { bytes: 0, msgs: 0 }),
                closed: AtomicBool::new(false),
                abort: Mutex::new(None),
                closed_tx,
            }),
            rx: Arc::new(Mutex::new(Some(rx))),
            closed_rx,
        }
    }

    pub fn closed_rx(&self) -> watch::Receiver<bool> {
        self.closed_rx.clone()
    }

    pub fn take_receiver(&self) -> Option<UnboundedReceiver<Outbound>> {
        self.rx.lock().expect("rx").take()
    }

    pub fn set_abort(&self, handle: AbortHandle) {
        *self.shared.abort.lock().expect("abort") = Some(handle);
    }

    pub fn is_disconnected(&self) -> bool {
        self.shared.closed.load(Ordering::Relaxed)
    }

    pub fn enqueue(&self, frame: Bytes) -> Result<(), EnqueueError> {
        if self.is_disconnected() {
            return Err(EnqueueError::Disconnected);
        }
        let mut pending = self.shared.pending.lock().expect("pending");
        if pending.bytes + frame.len() > MAX_PENDING_BYTES {
            drop(pending);
            self.disconnect();
            return Err(EnqueueError::PendingBytes);
        }
        if pending.msgs + 1 > MAX_PENDING_MSGS {
            drop(pending);
            self.disconnect();
            return Err(EnqueueError::PendingMsgs);
        }
        pending.bytes += frame.len();
        pending.msgs += 1;
        let tx = self.shared.tx.lock().expect("tx");
        let Some(tx) = tx.as_ref() else {
            return Err(EnqueueError::Disconnected);
        };
        tx.send(Outbound::Text(frame))
            .map_err(|_| EnqueueError::Disconnected)
    }

    pub fn enqueue_pong(&self, payload: Vec<u8>) {
        if self.is_disconnected() {
            return;
        }
        if let Some(tx) = self.shared.tx.lock().expect("tx").as_ref() {
            let _ = tx.send(Outbound::Pong(payload));
        }
    }

    pub fn ack_written(&self, nbytes: usize) {
        let mut pending = self.shared.pending.lock().expect("pending");
        pending.bytes = pending.bytes.saturating_sub(nbytes);
        pending.msgs = pending.msgs.saturating_sub(1);
    }

    pub fn disconnect(&self) {
        self.shared.closed.store(true, Ordering::Relaxed);
        let _ = self.shared.closed_tx.send(true);
        self.shared.tx.lock().expect("tx").take();
        if let Some(handle) = self.shared.abort.lock().expect("abort").take() {
            handle.abort();
        }
    }
}

impl Default for ConnOut {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disconnects_when_pending_bytes_pass_8_mib() {
        let conn = ConnOut::new();
        let frame = Bytes::from(vec![b'x'; 64 * 1024]);
        let mut accepted = 0usize;
        loop {
            match conn.enqueue(frame.clone()) {
                Ok(()) => accepted += 1,
                Err(EnqueueError::PendingBytes) => break,
                Err(err) => panic!("unexpected {err:?} after {accepted}"),
            }
        }
        assert!(conn.is_disconnected());
        assert!(accepted < MAX_PENDING_MSGS);
        assert_eq!(accepted * frame.len(), MAX_PENDING_BYTES);
        assert!(matches!(
            conn.enqueue(Bytes::from_static(b"more")),
            Err(EnqueueError::Disconnected)
        ));
    }
}
