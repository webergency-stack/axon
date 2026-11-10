use std::collections::BTreeMap;
use std::fmt::{self, Debug};
use std::ops::RangeBounds;
use std::sync::Arc;

use webergency_stack_core::consensus::storage::{LogFlushed, LogState, RaftLogReader, RaftLogStorage};
use webergency_stack_core::consensus::{LogId, RaftLogId, RaftTypeConfig, StorageError, Vote};
use webergency_stack_core::rt::AsyncRwLock;

#[derive(Clone)]
pub struct MemoryRaftLogStore<C: RaftTypeConfig> {
    vote: Arc<AsyncRwLock<Option<Vote<C::NodeId>>>>,
    log: Arc<AsyncRwLock<BTreeMap<u64, C::Entry>>>,
    last_purged: Arc<AsyncRwLock<Option<LogId<C::NodeId>>>>,
}

impl<C: RaftTypeConfig> Debug for MemoryRaftLogStore<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryRaftLogStore").finish_non_exhaustive()
    }
}

impl<C: RaftTypeConfig> Default for MemoryRaftLogStore<C> {
    fn default() -> Self {
        Self {
            vote: Arc::new(AsyncRwLock::new(None)),
            log: Arc::new(AsyncRwLock::new(BTreeMap::new())),
            last_purged: Arc::new(AsyncRwLock::new(None)),
        }
    }
}

impl<C: RaftTypeConfig> MemoryRaftLogStore<C> {
    pub fn new() -> Self {
        Self::default()
    }
}

#[derive(Clone)]
pub struct MemoryRaftLogReader<C: RaftTypeConfig> {
    log: Arc<AsyncRwLock<BTreeMap<u64, C::Entry>>>,
}

impl<C: RaftTypeConfig> Debug for MemoryRaftLogReader<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryRaftLogReader")
            .finish_non_exhaustive()
    }
}

impl<C: RaftTypeConfig> RaftLogReader<C> for MemoryRaftLogReader<C>
where
    C::Entry: Clone,
{
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + Send>(
        &mut self,
        range: RB,
    ) -> Result<Vec<C::Entry>, StorageError<C::NodeId>> {
        let log = self.log.read().await;
        let entries = log.range(range).map(|(_, v)| v.clone()).collect();
        Ok(entries)
    }
}

impl<C: RaftTypeConfig> RaftLogReader<C> for MemoryRaftLogStore<C>
where
    C::Entry: Clone,
{
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + Send>(
        &mut self,
        range: RB,
    ) -> Result<Vec<C::Entry>, StorageError<C::NodeId>> {
        let log = self.log.read().await;
        let entries = log.range(range).map(|(_, v)| v.clone()).collect();
        Ok(entries)
    }
}

impl<C: RaftTypeConfig> RaftLogStorage<C> for MemoryRaftLogStore<C>
where
    C::Entry: Clone + RaftLogId<C::NodeId>,
{
    type LogReader = MemoryRaftLogReader<C>;

    async fn get_log_state(&mut self) -> Result<LogState<C>, StorageError<C::NodeId>> {
        let log = self.log.read().await;
        let last_purged = *self.last_purged.read().await;
        let last_log_id = log
            .values()
            .last()
            .map(|e| *e.get_log_id())
            .or(last_purged);

        Ok(LogState {
            last_purged_log_id: last_purged,
            last_log_id,
        })
    }

    async fn save_vote(&mut self, vote: &Vote<C::NodeId>) -> Result<(), StorageError<C::NodeId>> {
        let mut v = self.vote.write().await;
        *v = Some(*vote);
        Ok(())
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<C::NodeId>>, StorageError<C::NodeId>> {
        let v = self.vote.read().await;
        Ok(*v)
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: LogFlushed<C>,
    ) -> Result<(), StorageError<C::NodeId>>
    where
        I: IntoIterator<Item = C::Entry> + Send,
        I::IntoIter: Send,
    {
        let mut log = self.log.write().await;
        for entry in entries {
            let index = entry.get_log_id().index;
            log.insert(index, entry);
        }
        callback.log_io_completed(Ok(()));
        Ok(())
    }

    async fn truncate(&mut self, log_id: LogId<C::NodeId>) -> Result<(), StorageError<C::NodeId>> {
        let mut log = self.log.write().await;
        let _ = log.split_off(&log_id.index);
        Ok(())
    }

    async fn purge(&mut self, log_id: LogId<C::NodeId>) -> Result<(), StorageError<C::NodeId>> {
        let mut last_purged = self.last_purged.write().await;
        *last_purged = Some(log_id);

        let mut log = self.log.write().await;
        *log = log.split_off(&(log_id.index + 1));
        Ok(())
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        MemoryRaftLogReader {
            log: self.log.clone(),
        }
    }
}

pub type RaftLogStore<C> = MemoryRaftLogStore<C>;
