//! Raft state machine: applies `meta_sm::apply` and mirrors into `ArcSwap`.

use std::io::{self, Cursor};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use arc_swap::ArcSwap;
use futures::Stream;
use futures::TryStreamExt;
use openraft::alias::{LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf};
use openraft::storage::EntryResponder;
use openraft::storage::RaftStateMachine;
use openraft::EntryPayload;
use openraft::OptionalSend;
use openraft::RaftSnapshotBuilder;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use super::meta_sm::{self, Meta, MetaResponse};

#[derive(Serialize, Deserialize)]
struct SnapshotBody {
    meta: Meta,
}

#[derive(Debug)]
struct Inner {
    last_applied_log: Option<LogIdOf<super::MetaRaftConfig>>,
    last_membership: StoredMembershipOf<super::MetaRaftConfig>,
    meta: Meta,
    snapshot: Option<StoredSnapshot>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct StoredSnapshot {
    meta: SnapshotMetaOf<super::MetaRaftConfig>,
    data: Vec<u8>,
}

#[derive(Clone)]
pub struct MetaStateMachine {
    inner: Arc<Mutex<Inner>>,
    mirror: Arc<ArcSwap<Meta>>,
    applied_index: Arc<AtomicU64>,
}

impl MetaStateMachine {
    pub fn new(
        hash_length: usize,
        mirror: Arc<ArcSwap<Meta>>,
        applied_index: Arc<AtomicU64>,
    ) -> Self {
        let meta = Meta::new(hash_length);
        mirror.store(Arc::new(meta.clone()));
        Self {
            inner: Arc::new(Mutex::new(Inner {
                last_applied_log: None,
                last_membership: StoredMembershipOf::<super::MetaRaftConfig>::default(),
                meta,
                snapshot: None,
            })),
            mirror,
            applied_index,
        }
    }
}

impl RaftSnapshotBuilder<super::MetaRaftConfig> for MetaStateMachine {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn build_snapshot(
        &mut self,
    ) -> Result<SnapshotOf<super::MetaRaftConfig, Self::SnapshotData>, io::Error> {
        let mut inner = self.inner.lock().await;
        let body = SnapshotBody {
            meta: inner.meta.clone(),
        };
        let data =
            bincode::serialize(&body).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        let snap_meta = SnapshotMetaOf::<super::MetaRaftConfig> {
            last_log_id: inner.last_applied_log,
            last_membership: inner.last_membership.clone(),
        };
        inner.snapshot = Some(StoredSnapshot {
            meta: snap_meta.clone(),
            data: data.clone(),
        });
        Ok(SnapshotOf::<super::MetaRaftConfig, _> {
            meta: snap_meta,
            snapshot: Cursor::new(data),
        })
    }
}

impl RaftStateMachine<super::MetaRaftConfig> for MetaStateMachine {
    type SnapshotData = Cursor<Vec<u8>>;
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<
        (
            Option<LogIdOf<super::MetaRaftConfig>>,
            StoredMembershipOf<super::MetaRaftConfig>,
        ),
        io::Error,
    > {
        let inner = self.inner.lock().await;
        Ok((inner.last_applied_log, inner.last_membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: Stream<Item = Result<EntryResponder<super::MetaRaftConfig>, io::Error>>
            + Unpin
            + OptionalSend,
    {
        let mut inner = self.inner.lock().await;
        while let Some((entry, responder)) = entries.try_next().await? {
            inner.last_applied_log = Some(entry.log_id);
            self.applied_index
                .store(entry.log_id.index, Ordering::Relaxed);
            let response = match &entry.payload {
                EntryPayload::Blank => MetaResponse::Applied(meta_sm::ApplyOutcome::Ack),
                EntryPayload::Normal(cmd) => match meta_sm::apply(&mut inner.meta, cmd.clone()) {
                    Ok(outcome) => MetaResponse::Applied(outcome),
                    Err(err) => MetaResponse::Rejected(err),
                },
                EntryPayload::Membership(mem) => {
                    inner.last_membership = StoredMembershipOf::<super::MetaRaftConfig>::new(
                        Some(entry.log_id),
                        mem.clone(),
                    );
                    MetaResponse::Applied(meta_sm::ApplyOutcome::Ack)
                }
            };
            self.mirror.store(Arc::new(inner.meta.clone()));
            if let Some(responder) = responder {
                responder.send(response);
            }
        }
        Ok(())
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<super::MetaRaftConfig>,
        snapshot: Self::SnapshotData,
    ) -> Result<(), io::Error> {
        let body: SnapshotBody = bincode::deserialize(snapshot.get_ref())
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        let mut inner = self.inner.lock().await;
        inner.last_applied_log = meta.last_log_id;
        if let Some(id) = meta.last_log_id {
            self.applied_index.store(id.index, Ordering::Relaxed);
        }
        inner.last_membership = meta.last_membership.clone();
        inner.meta = body.meta;
        inner.snapshot = Some(StoredSnapshot {
            meta: meta.clone(),
            data: snapshot.into_inner(),
        });
        self.mirror.store(Arc::new(inner.meta.clone()));
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<super::MetaRaftConfig, Self::SnapshotData>>, io::Error> {
        let inner = self.inner.lock().await;
        Ok(inner
            .snapshot
            .as_ref()
            .map(|snap| SnapshotOf::<super::MetaRaftConfig, _> {
                meta: snap.meta.clone(),
                snapshot: Cursor::new(snap.data.clone()),
            }))
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }
}
