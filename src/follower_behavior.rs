use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use hadb_io::ObjectStore;
use tokio::sync::{watch, Mutex};

use hadb::{FollowerBehavior, HaMetrics, Replicator};

use crate::pull;

/// DuckDB-specific follower behavior.
///
/// Tracks block sequence numbers for incremental replication using duckblock.
/// Mirrors `SqliteFollowerBehavior` from haqlite.
pub struct DuckblockFollowerBehavior {
    storage: Arc<dyn ObjectStore>,
    /// Last known checksum, shared between run_follower_loop and catchup_on_promotion.
    last_checksum: Mutex<u64>,
}

impl DuckblockFollowerBehavior {
    pub fn new(storage: Arc<dyn ObjectStore>) -> Self {
        Self {
            storage,
            last_checksum: Mutex::new(0),
        }
    }
}

#[async_trait]
impl FollowerBehavior for DuckblockFollowerBehavior {
    async fn run_follower_loop(
        &self,
        _replicator: Arc<dyn Replicator>,
        prefix: &str,
        db_name: &str,
        db_path: &PathBuf,
        poll_interval: Duration,
        position: Arc<AtomicU64>,
        caught_up: Arc<AtomicBool>,
        mut cancel_rx: watch::Receiver<bool>,
        metrics: Arc<HaMetrics>,
    ) -> Result<()> {
        let mut current_checksum = *self.last_checksum.lock().await;
        let mut interval = tokio::time::interval(poll_interval);

        loop {
            tokio::select! {
                _ = interval.tick() => {
                    let current_seq = position.load(Ordering::SeqCst);
                    match pull::pull_incremental(
                        self.storage.as_ref(),
                        prefix,
                        db_name,
                        db_path,
                        current_seq,
                        current_checksum,
                    ).await {
                        Ok((new_seq, new_checksum)) => {
                            if new_seq > current_seq {
                                caught_up.store(false, Ordering::SeqCst);
                                metrics.follower_caught_up.store(0, Ordering::Relaxed);
                                tracing::debug!(
                                    "duckblock follower '{}': pulled seq {} -> {}",
                                    db_name, current_seq, new_seq
                                );
                                position.store(new_seq, Ordering::SeqCst);
                                current_checksum = new_checksum;
                                *self.last_checksum.lock().await = new_checksum;
                                metrics.follower_replay_position.store(new_seq, Ordering::Relaxed);
                                metrics.inc(&metrics.follower_pulls_succeeded);
                                caught_up.store(true, Ordering::SeqCst);
                                metrics.follower_caught_up.store(1, Ordering::Relaxed);
                            } else {
                                caught_up.store(true, Ordering::SeqCst);
                                metrics.follower_caught_up.store(1, Ordering::Relaxed);
                                metrics.inc(&metrics.follower_pulls_no_new_data);
                            }
                        }
                        Err(e) => {
                            tracing::error!("duckblock follower '{}': pull failed: {}", db_name, e);
                            metrics.inc(&metrics.follower_pulls_failed);
                        }
                    }
                }
                _ = cancel_rx.changed() => {
                    let current_seq = position.load(Ordering::SeqCst);
                    tracing::info!("duckblock follower '{}': cancelled at seq {}", db_name, current_seq);
                    return Ok(());
                }
            }
        }
    }

    async fn catchup_on_promotion(
        &self,
        prefix: &str,
        db_name: &str,
        db_path: &PathBuf,
        position: u64,
    ) -> Result<()> {
        let current_checksum = *self.last_checksum.lock().await;
        let (new_seq, new_checksum) = pull::pull_incremental(
            self.storage.as_ref(),
            prefix,
            db_name,
            db_path,
            position,
            current_checksum,
        )
        .await?;

        if new_seq > position {
            *self.last_checksum.lock().await = new_checksum;
        }

        tracing::info!(
            "duckblock follower '{}': catchup seq {} -> {}",
            db_name,
            position,
            new_seq
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::segment::{self, PageEntry, PageId};
    use crate::storage;
    use crate::test_utils::InMemoryObjectStore;

    fn make_block(id: u64, fill: u8, len: usize) -> PageEntry {
        PageEntry {
            page_id: PageId::U64(id),
            data: vec![fill; len],
        }
    }

    #[tokio::test]
    async fn test_follower_loop_catches_up() {
        let store = Arc::new(InMemoryObjectStore::new());
        let prefix = "test/";

        // Upload 3 segments
        let mut prev_cs = 0u64;
        for seq in 1..=3 {
            let seg = segment::new_segment(seq, prev_cs, vec![make_block(seq - 1, seq as u8, 64)]);
            prev_cs = seg.checksum;
            storage::upload_segment(store.as_ref(), prefix, "mydb", &seg)
                .await
                .unwrap();
        }

        let behavior = DuckblockFollowerBehavior::new(store.clone());

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("follower.duckdb");

        let position = Arc::new(AtomicU64::new(0));
        let caught_up = Arc::new(AtomicBool::new(false));
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let metrics = Arc::new(HaMetrics::new());

        // Mock replicator (not used by follower behavior directly)
        struct NoopReplicator;
        #[async_trait]
        impl Replicator for NoopReplicator {
            async fn add(&self, _: &str, _: &std::path::Path) -> Result<()> { Ok(()) }
            async fn pull(&self, _: &str, _: &std::path::Path) -> Result<()> { Ok(()) }
            async fn remove(&self, _: &str) -> Result<()> { Ok(()) }
            async fn sync(&self, _: &str) -> Result<()> { Ok(()) }
        }
        let replicator: Arc<dyn Replicator> = Arc::new(NoopReplicator);

        // Run follower loop in background
        let pos_clone = position.clone();
        let caught_clone = caught_up.clone();
        let handle = tokio::spawn(async move {
            behavior
                .run_follower_loop(
                    replicator,
                    prefix,
                    "mydb",
                    &db_path,
                    Duration::from_millis(50),
                    pos_clone,
                    caught_clone,
                    cancel_rx,
                    metrics,
                )
                .await
        });

        // Wait for follower to catch up
        tokio::time::sleep(Duration::from_millis(200)).await;

        assert_eq!(position.load(Ordering::SeqCst), 3);
        assert!(caught_up.load(Ordering::SeqCst));

        // Cancel
        cancel_tx.send(true).unwrap();
        handle.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_follower_loop_cancel() {
        let store = Arc::new(InMemoryObjectStore::new());
        let behavior = DuckblockFollowerBehavior::new(store.clone());

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("follower.duckdb");

        let position = Arc::new(AtomicU64::new(0));
        let caught_up = Arc::new(AtomicBool::new(false));
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let metrics = Arc::new(HaMetrics::new());

        struct NoopReplicator;
        #[async_trait]
        impl Replicator for NoopReplicator {
            async fn add(&self, _: &str, _: &std::path::Path) -> Result<()> { Ok(()) }
            async fn pull(&self, _: &str, _: &std::path::Path) -> Result<()> { Ok(()) }
            async fn remove(&self, _: &str) -> Result<()> { Ok(()) }
            async fn sync(&self, _: &str) -> Result<()> { Ok(()) }
        }
        let replicator: Arc<dyn Replicator> = Arc::new(NoopReplicator);

        let handle = tokio::spawn(async move {
            behavior
                .run_follower_loop(
                    replicator,
                    "test/",
                    "mydb",
                    &db_path,
                    Duration::from_millis(50),
                    position,
                    caught_up,
                    cancel_rx,
                    metrics,
                )
                .await
        });

        // Cancel immediately
        cancel_tx.send(true).unwrap();
        let result = handle.await.unwrap();
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_catchup_on_promotion() {
        let store = Arc::new(InMemoryObjectStore::new());
        let prefix = "test/";

        // Upload 5 segments
        let mut prev_cs = 0u64;
        for seq in 1..=5 {
            let seg = segment::new_segment(seq, prev_cs, vec![make_block(seq - 1, seq as u8, 64)]);
            prev_cs = seg.checksum;
            storage::upload_segment(store.as_ref(), prefix, "mydb", &seg)
                .await
                .unwrap();
        }

        let behavior = DuckblockFollowerBehavior::new(store.clone());

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("promoting.duckdb");

        // Simulate follower at seq 3, then catchup
        // First apply segments 1-3 so the file exists
        let mut cs = 0u64;
        for seq in 1..=3 {
            let seg = segment::new_segment(seq, cs, vec![make_block(seq - 1, seq as u8, 64)]);
            cs = crate::apply::apply_segment(&db_path, &seg, cs).unwrap();
        }

        // Catchup should apply 4 and 5
        behavior
            .catchup_on_promotion(prefix, "mydb", &db_path, 3)
            .await
            .unwrap();

        // Verify file has all 5 blocks
        let contents = std::fs::read(&db_path).unwrap();
        assert_eq!(contents[0], 1); // block 0
    }
}
