//! fjall-backed Raft log with CRC-framed records and one fsync per append batch.

use std::fmt::Debug;
use std::io;
use std::marker::PhantomData;
use std::ops::RangeBounds;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use crc32fast::Hasher;
use fjall::{Database, Keyspace, KeyspaceCreateOptions, PersistMode, Readable};
use openraft::alias::{EntryOf, LogIdOf, VoteOf};
use openraft::entry::RaftEntry;
use openraft::storage::{IOFlushed, RaftLogStorage};
use openraft::type_config::TypeConfigExt;
use openraft::LogState;
use openraft::OptionalSend;
use openraft::RaftLogReader;
use openraft::RaftTypeConfig;
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::config::FsyncMode;

const KEY_VOTE: &[u8] = b"vote";
const KEY_PURGED: &[u8] = b"purged";

#[derive(Clone)]
pub struct LogStore<C>
where
    C: RaftTypeConfig,
{
    db: Database,
    meta: Keyspace,
    logs: Keyspace,
    fsync: FsyncMode,
    syncs: Arc<AtomicU64>,
    _p: PhantomData<C>,
}

impl<C> LogStore<C>
where
    C: RaftTypeConfig,
{
    pub fn open<P: AsRef<Path>>(
        path: P,
        fsync: FsyncMode,
        syncs: Arc<AtomicU64>,
    ) -> Result<Self, io::Error> {
        let db = Database::builder(path).open().map_err(io::Error::other)?;
        Self::new(db, fsync, syncs)
    }

    pub fn new(db: Database, fsync: FsyncMode, syncs: Arc<AtomicU64>) -> Result<Self, io::Error> {
        let meta = db
            .keyspace("raft-meta", KeyspaceCreateOptions::default)
            .map_err(io::Error::other)?;
        let logs = db
            .keyspace("raft-logs", KeyspaceCreateOptions::default)
            .map_err(io::Error::other)?;
        Ok(Self {
            db,
            meta,
            logs,
            fsync,
            syncs,
            _p: PhantomData,
        })
    }

    fn persist_mode(&self) -> PersistMode {
        match self.fsync {
            FsyncMode::Full => PersistMode::SyncAll,
            FsyncMode::Plain => PersistMode::SyncData,
        }
    }

    fn set_meta<T: Serialize>(&self, key: &[u8], value: &T) -> Result<(), io::Error> {
        let bytes = encode_record(&serialize_json(value)?)?;
        self.meta.insert(key, bytes).map_err(io::Error::other)?;
        self.db
            .persist(self.persist_mode())
            .map_err(io::Error::other)?;
        Ok(())
    }

    fn get_meta<T: DeserializeOwned>(&self, key: &[u8]) -> Result<Option<T>, io::Error> {
        let Some(bytes) = self.meta.get(key).map_err(io::Error::other)? else {
            return Ok(None);
        };
        match decode_record(&bytes) {
            Ok(payload) => Ok(Some(deserialize_json(&payload)?)),
            Err(_) => Ok(None),
        }
    }

    fn heal_torn_tail(&self) -> Result<(), io::Error> {
        let Some(item) = self.logs.last_key_value() else {
            return Ok(());
        };
        let (key, value) = item.into_inner().map_err(io::Error::other)?;
        let key = key.to_vec();
        if decode_record(&value).is_ok() {
            return Ok(());
        }
        self.logs.remove(&key).map_err(io::Error::other)
    }

    fn truncate_after_sync(&self, last_log_id: Option<LogIdOf<C>>) -> Result<(), io::Error> {
        let start = last_log_id.map_or(0, |id| id.index() + 1);
        let mut batch = self.db.batch();
        for item in self.logs.range(index_key(start)..) {
            batch.remove(&self.logs, item.key().map_err(io::Error::other)?);
        }
        batch.commit().map_err(io::Error::other)
    }
}

impl<C> RaftLogReader<C> for LogStore<C>
where
    C: RaftTypeConfig,
{
    async fn try_get_log_entries<RB>(&mut self, range: RB) -> Result<Vec<C::Entry>, io::Error>
    where
        RB: RangeBounds<u64> + Clone + Debug + OptionalSend,
    {
        let start = range.start_bound().map(|i| index_key(*i));
        let end = range.end_bound().map(|i| index_key(*i));
        let mut entries = Vec::new();
        for item in self.db.snapshot().range(&self.logs, (start, end)) {
            let (key, value) = item.into_inner().map_err(io::Error::other)?;
            let index = key_index(&key)?;
            let payload = decode_record(&value)?;
            let entry: EntryOf<C> = deserialize_json(&payload)?;
            if entry.index() != index {
                return Err(invalid_data(format!(
                    "log entry {} stored at {}",
                    entry.index(),
                    index
                )));
            }
            entries.push(entry);
        }
        Ok(entries)
    }

    async fn read_vote(&mut self) -> Result<Option<VoteOf<C>>, io::Error> {
        self.get_meta(KEY_VOTE)
    }
}

impl<C> RaftLogStorage<C> for LogStore<C>
where
    C: RaftTypeConfig,
{
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<C>, io::Error> {
        self.heal_torn_tail()?;
        let last_purged_log_id = self.get_meta(KEY_PURGED)?;
        let last_log_id = match self.logs.last_key_value() {
            Some(item) => {
                let value = item.value().map_err(io::Error::other)?;
                let payload = decode_record(&value)?;
                Some(deserialize_json::<EntryOf<C>>(&payload)?.log_id())
            }
            None => last_purged_log_id.clone(),
        };
        Ok(LogState {
            last_purged_log_id,
            last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<C>) -> Result<(), io::Error> {
        let store = self.clone();
        let vote = vote.clone();
        C::spawn_blocking(move || store.set_meta(KEY_VOTE, &vote)).await?
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<C>) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = EntryOf<C>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let mut batch = self.db.batch();
        for entry in entries {
            let payload = encode_record(&serialize_json(&entry)?)?;
            batch.insert(&self.logs, index_key(entry.index()), payload);
        }
        batch.commit().map_err(io::Error::other)?;
        let mode = self.persist_mode();
        self.db.persist(mode).map_err(io::Error::other)?;
        self.syncs.fetch_add(1, Ordering::Relaxed);
        callback.io_completed(Ok(()));
        Ok(())
    }

    async fn truncate_after(&mut self, last_log_id: Option<LogIdOf<C>>) -> Result<(), io::Error> {
        self.truncate_after_sync(last_log_id)
    }

    async fn purge(&mut self, log_id: LogIdOf<C>) -> Result<(), io::Error> {
        let start = self
            .get_meta::<LogIdOf<C>>(KEY_PURGED)?
            .map_or(0, |purged| purged.index() + 1);
        let end = log_id.index();
        let mut batch = self.db.batch();
        batch.insert(
            &self.meta,
            KEY_PURGED,
            encode_record(&serialize_json(&log_id)?)?,
        );
        if start <= end {
            for item in self.logs.range(index_key(start)..=index_key(end)) {
                batch.remove(&self.logs, item.key().map_err(io::Error::other)?);
            }
        }
        batch.commit().map_err(io::Error::other)
    }
}

fn encode_record(payload: &[u8]) -> Result<Vec<u8>, io::Error> {
    let mut hasher = Hasher::new();
    hasher.update(payload);
    let crc = hasher.finalize();
    let mut out = Vec::with_capacity(8 + payload.len());
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(payload);
    Ok(out)
}

fn decode_record(bytes: &[u8]) -> Result<Vec<u8>, io::Error> {
    if bytes.len() < 8 {
        return Err(invalid_data("record too short".into()));
    }
    let crc = u32::from_le_bytes(bytes[0..4].try_into().unwrap());
    let len = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
    if bytes.len() < 8 + len {
        return Err(invalid_data("truncated record".into()));
    }
    let payload = &bytes[8..8 + len];
    let mut hasher = Hasher::new();
    hasher.update(payload);
    if hasher.finalize() != crc {
        return Err(invalid_data("crc mismatch".into()));
    }
    Ok(payload.to_vec())
}

fn index_key(index: u64) -> [u8; 8] {
    index.to_be_bytes()
}

fn key_index(key: &[u8]) -> Result<u64, io::Error> {
    let bytes: [u8; 8] = key
        .try_into()
        .map_err(|_| invalid_data(format!("bad log key {:?}", key)))?;
    Ok(u64::from_be_bytes(bytes))
}

fn serialize_json<T: Serialize>(value: &T) -> Result<Vec<u8>, io::Error> {
    serde_json::to_vec(value).map_err(|e| invalid_data(e.to_string()))
}

fn deserialize_json<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, io::Error> {
    serde_json::from_slice(bytes).map_err(|e| invalid_data(e.to_string()))
}

fn invalid_data(message: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use openraft::storage::IOFlushed;
    use openraft::testing::blank_ent;
    use openraft::testing::log::StoreBuilder;
    use openraft::testing::log::Suite;
    use openraft::Vote;
    use openraft_memstore::BlockConfig;
    use openraft_memstore::MemStateMachine;
    use openraft_memstore::TypeConfig as MemConfig;
    use tempfile::TempDir;

    use super::*;

    struct FjallBuilder {
        fsync: FsyncMode,
    }

    impl StoreBuilder<MemConfig, LogStore<MemConfig>, Arc<MemStateMachine>, TempDir> for FjallBuilder {
        async fn build(
            &self,
        ) -> Result<
            (TempDir, LogStore<MemConfig>, Arc<MemStateMachine>),
            openraft::StorageError<MemConfig>,
        > {
            let dir = TempDir::new().expect("tempdir");
            let syncs = Arc::new(AtomicU64::new(0));
            let log = LogStore::open(dir.path(), self.fsync, syncs).expect("log store");
            let sm = Arc::new(MemStateMachine::new(BlockConfig::default()));
            Ok((dir, log, sm))
        }
    }

    #[test]
    fn openraft_storage_conformance() {
        MemConfig::run(async {
            Suite::test_all(FjallBuilder {
                fsync: FsyncMode::Plain,
            })
            .await
            .unwrap();
        });
    }

    #[test]
    fn torn_tail_crc_is_dropped() {
        MemConfig::run(async {
            let dir = TempDir::new().unwrap();
            let syncs = Arc::new(AtomicU64::new(0));
            let mut store =
                LogStore::<MemConfig>::open(dir.path(), FsyncMode::Plain, syncs).unwrap();
            let vote = Vote::new(1, 1);
            store.save_vote(&vote).await.unwrap();
            let (tx, rx) = MemConfig::oneshot();
            store
                .append(vec![blank_ent::<MemConfig>(1, 1, 1)], IOFlushed::signal(tx))
                .await
                .unwrap();
            rx.await.unwrap().unwrap();

            // Corrupt the tail record (simulate torn write).
            let key = index_key(1);
            store.logs.insert(key, b"bad-torn-write".to_vec()).unwrap();

            let state = store.get_log_state().await.unwrap();
            assert!(state.last_log_id.is_none() || state.last_log_id.unwrap().index() == 0);
        });
    }
}
