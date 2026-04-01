use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use hadb_io::ObjectStore;
use tokio::sync::RwLock;

use crate::pull;
use crate::segment::{self, PageEntry, PageId, BLOCK_SIZE};
use crate::state::SyncState;
use crate::storage;

/// DuckDB block-level replicator.
///
/// Implements `hadb::Replicator` for the Coordinator, plus `push_checkpoint`
/// which is called by the C++ FileSync to bundle dirty blocks into segments.
pub struct DuckblockReplicator {
    storage: Arc<dyn ObjectStore>,
    prefix: String,
    databases: RwLock<HashMap<String, SyncState>>,
}

impl DuckblockReplicator {
    pub fn new(storage: Arc<dyn ObjectStore>, prefix: &str) -> Self {
        Self {
            storage,
            prefix: prefix.to_string(),
            databases: RwLock::new(HashMap::new()),
        }
    }

    /// Push dirty blocks from a CHECKPOINT as a new segment.
    ///
    /// Called by the C++ FileSync after CHECKPOINT. Bundles all dirty blocks
    /// into a single segment with the next sequence number and uploads.
    /// Returns the new (seq, checksum).
    pub async fn push_checkpoint(
        &self,
        name: &str,
        blocks: Vec<PageEntry>,
    ) -> Result<(u64, u64)> {
        let mut dbs = self.databases.write().await;
        let state = dbs
            .get_mut(name)
            .ok_or_else(|| anyhow::anyhow!("database '{}' not registered", name))?;

        let next_seq = state.current_seq + 1;
        let seg = segment::new_segment(next_seq, state.last_checksum, blocks);

        storage::upload_segment(self.storage.as_ref(), &self.prefix, name, &seg).await?;

        state.current_seq = next_seq;
        state.last_checksum = seg.checksum;

        tracing::info!(
            "duckblock: pushed checkpoint for '{}' seq={} checksum={:#018x}",
            name,
            next_seq,
            seg.checksum
        );

        Ok((next_seq, seg.checksum))
    }

    /// Get the current sync state for a database (for testing/diagnostics).
    pub async fn state(&self, name: &str) -> Option<SyncState> {
        self.databases.read().await.get(name).cloned()
    }
}

#[async_trait]
impl hadb::Replicator for DuckblockReplicator {
    /// Register a database and take an initial snapshot.
    ///
    /// Reads the entire .duckdb file, splits into 256KB blocks,
    /// and uploads as a snapshot segment (generation 0001).
    async fn add(&self, name: &str, path: &Path) -> Result<()> {
        let file_data = tokio::fs::read(path).await?;

        let block_size = BLOCK_SIZE as usize;
        let mut blocks = Vec::new();
        let mut offset = 0usize;
        let mut block_id = 0u64;
        while offset < file_data.len() {
            let end = (offset + block_size).min(file_data.len());
            blocks.push(PageEntry {
                page_id: PageId::U64(block_id),
                data: file_data[offset..end].to_vec(),
            });
            offset = end;
            block_id += 1;
        }

        let seg = segment::new_segment(1, 0, blocks);
        storage::upload_snapshot(self.storage.as_ref(), &self.prefix, name, &seg).await?;

        let state = SyncState {
            db_name: name.to_string(),
            db_path: path.to_path_buf(),
            current_seq: 1,
            last_checksum: seg.checksum,
        };
        self.databases.write().await.insert(name.to_string(), state);

        tracing::info!(
            "duckblock: added '{}' ({} bytes, {} blocks, snapshot seq=1)",
            name,
            file_data.len(),
            block_id
        );
        Ok(())
    }

    /// Pull updates from S3 and apply to local file (follower restore/catch-up).
    async fn pull(&self, name: &str, path: &Path) -> Result<()> {
        let current_seq = {
            let dbs = self.databases.read().await;
            match dbs.get(name) {
                Some(state) => state.current_seq,
                None => 0,
            }
        };

        // Restore from snapshot if at seq 0
        if current_seq == 0 {
            if let Some(snap_disc) =
                storage::discover_latest_snapshot_for_db(self.storage.as_ref(), &self.prefix, name).await?
            {
                let snap = storage::download_segment(self.storage.as_ref(), &snap_disc.key).await?;
                crate::apply::apply_segment(path, &snap, 0)?;

                let mut dbs = self.databases.write().await;
                dbs.insert(
                    name.to_string(),
                    SyncState {
                        db_name: name.to_string(),
                        db_path: path.to_path_buf(),
                        current_seq: snap.header.seq,
                        last_checksum: snap.checksum,
                    },
                );

                tracing::info!("duckblock: restored '{}' from snapshot seq={}", name, snap.header.seq);
            }
        }

        // Apply incrementals
        let (current_seq, current_checksum) = {
            let dbs = self.databases.read().await;
            match dbs.get(name) {
                Some(state) => (state.current_seq, state.last_checksum),
                None => (0, 0),
            }
        };

        let (new_seq, new_checksum) = pull::pull_incremental(
            self.storage.as_ref(),
            &self.prefix,
            name,
            path,
            current_seq,
            current_checksum,
        )
        .await?;

        if new_seq > current_seq {
            let mut dbs = self.databases.write().await;
            let state = dbs
                .entry(name.to_string())
                .or_insert_with(|| SyncState::new(name, path.to_path_buf()));
            state.current_seq = new_seq;
            state.last_checksum = new_checksum;
        }

        Ok(())
    }

    async fn remove(&self, name: &str) -> Result<()> {
        self.databases.write().await.remove(name);
        tracing::info!("duckblock: removed '{}'", name);
        Ok(())
    }

    async fn sync(&self, _name: &str) -> Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::segment::block;
    use crate::test_utils::InMemoryObjectStore;
    use hadb::Replicator as _;

    #[tokio::test]
    async fn test_add_creates_snapshot() {
        let store = Arc::new(InMemoryObjectStore::new());
        let replicator = DuckblockReplicator::new(store.clone(), "test/");

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("test.duckdb");
        std::fs::write(&db_path, vec![0xAA; 1024]).unwrap();

        replicator.add("mydb", &db_path).await.unwrap();

        let snap = storage::discover_latest_snapshot_for_db(store.as_ref(), "test/", "mydb")
            .await
            .unwrap();
        assert!(snap.is_some());
        assert_eq!(snap.unwrap().seq, 1);

        let state = replicator.state("mydb").await.unwrap();
        assert_eq!(state.current_seq, 1);
    }

    #[tokio::test]
    async fn test_push_checkpoint_uploads_incremental() {
        let store = Arc::new(InMemoryObjectStore::new());
        let replicator = DuckblockReplicator::new(store.clone(), "test/");

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("test.duckdb");
        std::fs::write(&db_path, vec![0x00; 512]).unwrap();
        replicator.add("mydb", &db_path).await.unwrap();

        let blocks = vec![block(0, vec![0xBB; 64]), block(1, vec![0xCC; 128])];
        let (seq, _) = replicator.push_checkpoint("mydb", blocks).await.unwrap();
        assert_eq!(seq, 2);

        let discovered =
            storage::discover_segments_after(store.as_ref(), "test/", "mydb", 0)
                .await
                .unwrap();
        assert_eq!(discovered.len(), 1);
        assert_eq!(discovered[0].seq, 2);
    }

    #[tokio::test]
    async fn test_push_multiple_checkpoints() {
        let store = Arc::new(InMemoryObjectStore::new());
        let replicator = DuckblockReplicator::new(store.clone(), "test/");

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("test.duckdb");
        std::fs::write(&db_path, vec![0x00; 256]).unwrap();
        replicator.add("mydb", &db_path).await.unwrap();

        for i in 0..3 {
            let blocks = vec![block(i, vec![(i + 1) as u8; 32])];
            replicator.push_checkpoint("mydb", blocks).await.unwrap();
        }

        let state = replicator.state("mydb").await.unwrap();
        assert_eq!(state.current_seq, 4);
    }

    #[tokio::test]
    async fn test_push_unregistered_db_fails() {
        let store = Arc::new(InMemoryObjectStore::new());
        let replicator = DuckblockReplicator::new(store, "test/");

        let result = replicator
            .push_checkpoint("not_registered", vec![block(0, vec![0xAA; 32])])
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_pull_restores_from_snapshot_and_incrementals() {
        let store = Arc::new(InMemoryObjectStore::new());

        let leader = DuckblockReplicator::new(store.clone(), "test/");
        let dir = tempfile::tempdir().unwrap();
        let leader_path = dir.path().join("leader.duckdb");
        std::fs::write(&leader_path, vec![0xAA; 512]).unwrap();
        leader.add("mydb", &leader_path).await.unwrap();

        leader.push_checkpoint("mydb", vec![block(0, vec![0xBB; 64])]).await.unwrap();
        leader.push_checkpoint("mydb", vec![block(1, vec![0xCC; 128])]).await.unwrap();

        let follower = DuckblockReplicator::new(store.clone(), "test/");
        let follower_path = dir.path().join("follower.duckdb");

        follower.pull("mydb", &follower_path).await.unwrap();

        let follower_state = follower.state("mydb").await.unwrap();
        let leader_state = leader.state("mydb").await.unwrap();
        assert_eq!(follower_state.current_seq, leader_state.current_seq);
        assert_eq!(follower_state.last_checksum, leader_state.last_checksum);
        assert!(follower_path.exists());
    }

    #[tokio::test]
    async fn test_remove() {
        let store = Arc::new(InMemoryObjectStore::new());
        let replicator = DuckblockReplicator::new(store, "test/");

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("test.duckdb");
        std::fs::write(&db_path, vec![0x00; 256]).unwrap();
        replicator.add("mydb", &db_path).await.unwrap();
        assert!(replicator.state("mydb").await.is_some());

        replicator.remove("mydb").await.unwrap();
        assert!(replicator.state("mydb").await.is_none());
    }

    #[tokio::test]
    async fn test_add_nonexistent_path_fails() {
        let store = Arc::new(InMemoryObjectStore::new());
        let replicator = DuckblockReplicator::new(store, "test/");

        let result = replicator.add("mydb", Path::new("/nonexistent/path.duckdb")).await;
        assert!(result.is_err());
    }
}
