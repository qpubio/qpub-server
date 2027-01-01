//! Raft state machine for queue Group 1.

use std::io::{self, Cursor};
use std::sync::Arc;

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

use super::queue_sm::{self, ApplyOutcome, ApplySideEffect, QueueRaftResponse, QueueState};

#[derive(Serialize, Deserialize)]
struct SnapshotBody {
    state: QueueState,
}

#[derive(Debug)]
struct Inner {
    last_applied_log: Option<LogIdOf<super::QueueRaftConfig>>,
    last_membership: StoredMembershipOf<super::QueueRaftConfig>,
    state: QueueState,
    snapshot: Option<StoredSnapshot>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct StoredSnapshot {
    meta: SnapshotMetaOf<super::QueueRaftConfig>,
    data: Vec<u8>,
}

#[derive(Clone)]
pub struct QueueStateMachine {
    inner: Arc<Mutex<Inner>>,
}

impl QueueStateMachine {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(Inner {
                last_applied_log: None,
                last_membership: StoredMembershipOf::<super::QueueRaftConfig>::default(),
                state: QueueState::new(),
                snapshot: None,
            })),
        }
    }
}

impl RaftSnapshotBuilder<super::QueueRaftConfig> for QueueStateMachine {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn build_snapshot(
        &mut self,
    ) -> Result<SnapshotOf<super::QueueRaftConfig, Self::SnapshotData>, io::Error> {
        let mut inner = self.inner.lock().await;
        let body = SnapshotBody {
            state: inner.state.clone(),
        };
        // MessagePack: queue state has struct map keys (`QueueKey`) that JSON
        // cannot encode, and `serde_json::Value` payloads that bincode cannot.
        let data =
            rmp_serde::to_vec(&body).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        let snap_meta = SnapshotMetaOf::<super::QueueRaftConfig> {
            last_log_id: inner.last_applied_log,
            last_membership: inner.last_membership.clone(),
        };
        inner.snapshot = Some(StoredSnapshot {
            meta: snap_meta.clone(),
            data: data.clone(),
        });
        Ok(SnapshotOf::<super::QueueRaftConfig, _> {
            meta: snap_meta,
            snapshot: Cursor::new(data),
        })
    }
}

impl RaftStateMachine<super::QueueRaftConfig> for QueueStateMachine {
    type SnapshotData = Cursor<Vec<u8>>;
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<
        (
            Option<LogIdOf<super::QueueRaftConfig>>,
            StoredMembershipOf<super::QueueRaftConfig>,
        ),
        io::Error,
    > {
        let inner = self.inner.lock().await;
        Ok((inner.last_applied_log, inner.last_membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: Stream<Item = Result<EntryResponder<super::QueueRaftConfig>, io::Error>>
            + Unpin
            + OptionalSend,
    {
        let mut inner = self.inner.lock().await;
        while let Some((entry, responder)) = entries.try_next().await? {
            inner.last_applied_log = Some(entry.log_id);
            let response = match &entry.payload {
                EntryPayload::Blank => QueueRaftResponse::Applied(queue_sm::QueueResponse {
                    outcome: ApplyOutcome::Ack,
                    side_effect: ApplySideEffect::default(),
                }),
                EntryPayload::Normal(cmd) => match queue_sm::apply(&mut inner.state, cmd.clone()) {
                    Ok((outcome, side_effect)) => {
                        QueueRaftResponse::Applied(queue_sm::QueueResponse {
                            outcome,
                            side_effect,
                        })
                    }
                    Err(err) => QueueRaftResponse::Rejected(err),
                },
                EntryPayload::Membership(mem) => {
                    inner.last_membership = StoredMembershipOf::<super::QueueRaftConfig>::new(
                        Some(entry.log_id),
                        mem.clone(),
                    );
                    QueueRaftResponse::Applied(queue_sm::QueueResponse {
                        outcome: ApplyOutcome::Ack,
                        side_effect: ApplySideEffect::default(),
                    })
                }
            };
            if let Some(responder) = responder {
                responder.send(response);
            }
        }
        Ok(())
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<super::QueueRaftConfig>,
        snapshot: Self::SnapshotData,
    ) -> Result<(), io::Error> {
        let body: SnapshotBody = rmp_serde::from_slice(snapshot.get_ref())
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        let mut inner = self.inner.lock().await;
        inner.last_applied_log = meta.last_log_id;
        inner.last_membership = meta.last_membership.clone();
        inner.state = body.state;
        inner.snapshot = Some(StoredSnapshot {
            meta: meta.clone(),
            data: snapshot.into_inner(),
        });
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<super::QueueRaftConfig, Self::SnapshotData>>, io::Error> {
        let inner = self.inner.lock().await;
        Ok(inner
            .snapshot
            .as_ref()
            .map(|snap| SnapshotOf::<super::QueueRaftConfig, _> {
                meta: snap.meta.clone(),
                snapshot: Cursor::new(snap.data.clone()),
            }))
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }
}

impl Default for QueueStateMachine {
    fn default() -> Self {
        Self::new()
    }
}
