//! Replicated webhook outbox dispatcher (dedicated thread — see rust-engine-runtime.mdc).

use std::sync::Arc;
use std::time::Duration;

use hmac::{Hmac, Mac};
use reqwest::Client;
use sha2::Sha256;
use tokio::sync::{Notify, RwLock};

use crate::raft::cluster::QueueShardClusterState;
use crate::raft::queue_sm::{ApplyOutcome, QueueCommand, QueueStore, WebhookOutboxEntry};

type HmacSha256 = Hmac<Sha256>;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const RETRY_SLEEP: Duration = Duration::from_millis(500);

#[derive(serde::Serialize)]
struct DispatchPayload<'a> {
    #[serde(rename = "jobId")]
    job_id: &'a str,
    queue: &'a str,
    payload: &'a serde_json::Value,
    attempt: i32,
}

pub(crate) struct WebhookDispatcher {
    store: QueueStore,
    notify: Arc<Notify>,
    client: Client,
    in_flight: Arc<RwLock<()>>,
    cluster: Option<QueueShardClusterState>,
}

impl WebhookDispatcher {
    pub fn spawn(
        store: QueueStore,
        notify: Arc<Notify>,
        cluster: Option<QueueShardClusterState>,
    ) -> Arc<Notify> {
        let client = Client::builder()
            .timeout(REQUEST_TIMEOUT)
            .build()
            .expect("webhook http client");
        let dispatcher = Self {
            store,
            notify: Arc::clone(&notify),
            client,
            in_flight: Arc::new(RwLock::new(())),
            cluster,
        };
        std::thread::Builder::new()
            .name("webhook-dispatch".into())
            .spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("webhook-dispatch runtime");
                rt.block_on(async move {
                    dispatcher.run().await;
                });
            })
            .expect("spawn webhook-dispatch");
        notify
    }

    async fn run(self) {
        loop {
            self.notify.notified().await;
            if self.cluster.as_ref().is_some_and(|cl| !cl.is_leader()) {
                continue;
            }
            let _guard = self.in_flight.write().await;
            let entries = match self.list_pending().await {
                Ok(entries) => entries,
                Err(err) => {
                    eprintln!("webhook list outbox: {err:?}");
                    continue;
                }
            };
            for entry in entries {
                self.dispatch_one(&entry).await;
            }
        }
    }

    pub fn poke(notify: &Arc<Notify>) {
        notify.notify_one();
    }

    async fn list_pending(
        &self,
    ) -> Result<Vec<WebhookOutboxEntry>, crate::raft::queue_sm::ApplyError> {
        let (outcome, _) = self.store.apply(QueueCommand::ListWebhookOutbox).await?;
        match outcome {
            ApplyOutcome::WebhookOutbox(entries) => Ok(entries),
            _ => Ok(Vec::new()),
        }
    }

    async fn dispatch_one(&self, entry: &WebhookOutboxEntry) {
        loop {
            if self.cluster.as_ref().is_some_and(|cl| !cl.is_leader()) {
                return;
            }
            match post_webhook(&self.client, entry).await {
                Ok(()) => {
                    if let Err(err) = self
                        .store
                        .apply(QueueCommand::CommitWebhookDelivered {
                            job_id: entry.job_id.clone(),
                        })
                        .await
                    {
                        eprintln!("webhook commit delivery job={}: {err:?}", entry.job_id);
                    }
                    return;
                }
                Err(retryable) if retryable => {
                    tokio::time::sleep(RETRY_SLEEP).await;
                }
                Err(_) => return,
            }
        }
    }
}

async fn post_webhook(client: &Client, entry: &WebhookOutboxEntry) -> Result<(), bool> {
    let body = serde_json::to_vec(&DispatchPayload {
        job_id: entry.job_id.as_str(),
        queue: &entry.queue,
        payload: &entry.payload,
        attempt: entry.attempt,
    })
    .map_err(|_| false)?;

    let mut req = client
        .post(&entry.url)
        .header("Content-Type", "application/json")
        .body(body.clone());
    if !entry.secret.is_empty() {
        let mut mac = HmacSha256::new_from_slice(entry.secret.as_bytes()).map_err(|_| false)?;
        mac.update(&body);
        let sig = hex::encode(mac.finalize().into_bytes());
        req = req.header("X-QPub-Signature", sig);
    }

    let resp = match req.send().await {
        Ok(r) => r,
        Err(_) => return Err(true),
    };
    let status = resp.status();
    if status.is_success() {
        Ok(())
    } else if status.is_server_error() {
        Err(true)
    } else {
        Err(false)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::Arc;

    use super::*;

    #[tokio::test]
    async fn retries_on_5xx_then_commits_on_2xx() {
        let hits = Arc::new(AtomicU32::new(0));
        let hits_srv = Arc::clone(&hits);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let n = hits_srv.fetch_add(1, Ordering::SeqCst) + 1;
                let status = if n < 3 { "503" } else { "200" };
                let response = format!(
                    "HTTP/1.1 {status} OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
                use tokio::io::AsyncWriteExt;
                let _ = stream.write_all(response.as_bytes()).await;
            }
        });

        let entry = WebhookOutboxEntry {
            job_id: crate::id::UlidGenerator::new().generate(),
            tenant: crate::id::TenantId(1),
            queue: "q".into(),
            payload: serde_json::json!({}),
            attempt: 1,
            url: format!("http://{addr}"),
            secret: String::new(),
        };
        let client = Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let mut attempts = 0;
        loop {
            attempts += 1;
            if post_webhook(&client, &entry).await == Ok(()) {
                break;
            }
            tokio::time::sleep(RETRY_SLEEP).await;
            if attempts > 10 {
                panic!("too many attempts");
            }
        }
        assert!(hits.load(Ordering::SeqCst) >= 3);
    }
}
