use std::collections::BTreeMap;
use std::fmt::Debug;
use std::ops::RangeBounds;
use std::sync::Arc;
use tokio::sync::RwLock;

use openraft::storage::{LogFlushed, LogState, RaftLogReader, RaftLogStorage};
use openraft::{LogId, RaftLogId, RaftTypeConfig, StorageError, Vote};

#[derive(Debug, Clone)]
pub struct MemoryRaftLogStore<C: RaftTypeConfig> {
    vote: Arc<RwLock<Option<Vote<C::NodeId>>>>,
    log: Arc<RwLock<BTreeMap<u64, C::Entry>>>,
    last_purged: Arc<RwLock<Option<LogId<C::NodeId>>>>,
}

impl<C: RaftTypeConfig> Default for MemoryRaftLogStore<C> {
    fn default() -> Self {
        Self {
            vote: Arc::new(RwLock::new(None)),
            log: Arc::new(RwLock::new(BTreeMap::new())),
            last_purged: Arc::new(RwLock::new(None)),
        }
    }
}

impl<C: RaftTypeConfig> MemoryRaftLogStore<C> {
    pub fn new() -> Self {
        Self::default()
    }
}

#[derive(Debug, Clone)]
pub struct MemoryRaftLogReader<C: RaftTypeConfig> {
    log: Arc<RwLock<BTreeMap<u64, C::Entry>>>,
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
        let last_purged = self.last_purged.read().await.clone();
        let last_log_id = log
            .values()
            .last()
            .map(|e| e.get_log_id().clone())
            .or_else(|| last_purged.clone());

        Ok(LogState {
            last_purged_log_id: last_purged,
            last_log_id,
        })
    }

    async fn save_vote(&mut self, vote: &Vote<C::NodeId>) -> Result<(), StorageError<C::NodeId>> {
        let mut v = self.vote.write().await;
        *v = Some(vote.clone());
        Ok(())
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<C::NodeId>>, StorageError<C::NodeId>> {
        let v = self.vote.read().await;
        Ok(v.clone())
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
        let keys_to_remove: Vec<u64> = log.range(log_id.index..).map(|(&k, _)| k).collect();
        for k in keys_to_remove {
            log.remove(&k);
        }
        Ok(())
    }

    async fn purge(&mut self, log_id: LogId<C::NodeId>) -> Result<(), StorageError<C::NodeId>> {
        let mut last_purged = self.last_purged.write().await;
        *last_purged = Some(log_id.clone());

        let mut log = self.log.write().await;
        let keys_to_remove: Vec<u64> = log.range(..=log_id.index).map(|(&k, _)| k).collect();
        for k in keys_to_remove {
            log.remove(&k);
        }
        Ok(())
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        MemoryRaftLogReader {
            log: self.log.clone(),
        }
    }
}

pub type RaftLogStore<C> = MemoryRaftLogStore<C>;
