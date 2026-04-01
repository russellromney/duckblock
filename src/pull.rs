use std::path::Path;

use anyhow::Result;
use hadb_changeset::error::ChangesetError;
use hadb_io::ObjectStore;

use crate::apply::apply_segment;
use crate::segment;
use crate::storage;

/// Pull and apply new segments from object storage.
///
/// Discovers segments after `current_seq`, downloads them sequentially,
/// and applies them sequentially (checksum chain is serial).
///
/// Returns `(new_seq, new_checksum)`. If no new segments are found,
/// returns `(current_seq, current_checksum)` unchanged.
pub async fn pull_incremental(
    store: &dyn ObjectStore,
    prefix: &str,
    db_name: &str,
    db_path: &Path,
    current_seq: u64,
    current_checksum: u64,
) -> Result<(u64, u64)> {
    let new_segments =
        storage::discover_segments_after(store, prefix, db_name, current_seq).await?;

    if new_segments.is_empty() {
        return Ok((current_seq, current_checksum));
    }

    // Download sequentially, apply sequentially.
    let downloaded = download_segments(store, &new_segments).await?;

    let mut seq = current_seq;
    let mut checksum = current_checksum;
    let mut applied = 0u64;
    let mut skipped = 0u64;

    for (disc, data) in new_segments.iter().zip(downloaded.into_iter()) {
        let seg = match segment::decode(&data) {
            Ok(s) => s,
            Err(e) => {
                tracing::error!("failed to decode segment at {}: {}", disc.key, e);
                return Err(anyhow::anyhow!(
                    "failed to decode segment at {}: {}",
                    disc.key,
                    e
                ));
            }
        };

        match apply_segment(db_path, &seg, checksum) {
            Ok(new_checksum) => {
                seq = disc.seq;
                checksum = new_checksum;
                applied += 1;
            }
            Err(ChangesetError::ChainBroken { .. }) => {
                tracing::debug!(
                    "skipping stale segment at seq {} (previous lineage)",
                    disc.seq
                );
                skipped += 1;
                break;
            }
            Err(e) => {
                return Err(anyhow::anyhow!(
                    "failed to apply segment at {}: {}",
                    disc.key,
                    e
                ));
            }
        }
    }

    if applied > 0 {
        tracing::info!(
            "pulled {} segments (skipped {} stale), seq {} -> {}",
            applied,
            skipped,
            current_seq,
            seq
        );
    }

    Ok((seq, checksum))
}

/// Download segments sequentially, returning data in the same order.
async fn download_segments(
    store: &dyn ObjectStore,
    segments: &[storage::DiscoveredChangeset],
) -> Result<Vec<Vec<u8>>> {
    let mut results = Vec::with_capacity(segments.len());
    for seg in segments {
        results.push(store.download_bytes(&seg.key).await?);
    }
    Ok(results)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::segment::{self, PageEntry, PageId, Segment};
    use crate::test_utils::InMemoryObjectStore;
    use tempfile::NamedTempFile;

    fn make_block(id: u64, fill: u8, len: usize) -> PageEntry {
        PageEntry {
            page_id: PageId::U64(id),
            data: vec![fill; len],
        }
    }

    async fn upload_chain(
        store: &InMemoryObjectStore,
        prefix: &str,
        db_name: &str,
        segments: &[Segment],
    ) {
        for seg in segments {
            storage::upload_segment(store, prefix, db_name, seg)
                .await
                .expect("upload should succeed");
        }
    }

    fn build_chain(count: u64) -> Vec<Segment> {
        let mut segs = Vec::new();
        let mut prev_cs = 0u64;
        for seq in 1..=count {
            let seg = segment::new_segment(seq, prev_cs, vec![make_block(seq - 1, seq as u8, 64)]);
            prev_cs = seg.checksum;
            segs.push(seg);
        }
        segs
    }

    #[tokio::test]
    async fn test_pull_from_zero() {
        let store = InMemoryObjectStore::new();
        let chain = build_chain(3);
        upload_chain(&store, "test/", "mydb", &chain).await;

        let tmp = NamedTempFile::new().unwrap();
        let (seq, checksum) =
            pull_incremental(&store, "test/", "mydb", tmp.path(), 0, 0)
                .await
                .expect("pull should succeed");

        assert_eq!(seq, 3);
        assert_eq!(checksum, chain[2].checksum);
    }

    #[tokio::test]
    async fn test_pull_partial() {
        let store = InMemoryObjectStore::new();
        let chain = build_chain(5);
        upload_chain(&store, "test/", "mydb", &chain).await;

        let tmp = NamedTempFile::new().unwrap();
        let (seq, checksum) =
            pull_incremental(&store, "test/", "mydb", tmp.path(), 3, chain[2].checksum)
                .await
                .expect("pull should succeed");

        assert_eq!(seq, 5);
        assert_eq!(checksum, chain[4].checksum);
    }

    #[tokio::test]
    async fn test_pull_no_new_data() {
        let store = InMemoryObjectStore::new();
        let chain = build_chain(3);
        upload_chain(&store, "test/", "mydb", &chain).await;

        let tmp = NamedTempFile::new().unwrap();
        let (seq, checksum) =
            pull_incremental(&store, "test/", "mydb", tmp.path(), 3, chain[2].checksum)
                .await
                .expect("pull should succeed");

        assert_eq!(seq, 3);
        assert_eq!(checksum, chain[2].checksum);
    }

    #[tokio::test]
    async fn test_pull_empty_store() {
        let store = InMemoryObjectStore::new();
        let tmp = NamedTempFile::new().unwrap();

        let (seq, checksum) =
            pull_incremental(&store, "test/", "mydb", tmp.path(), 0, 0)
                .await
                .expect("pull should succeed");

        assert_eq!(seq, 0);
        assert_eq!(checksum, 0);
    }

    #[tokio::test]
    async fn test_pull_corrupt_segment() {
        let store = InMemoryObjectStore::new();
        store
            .insert(
                "test/mydb/0000/0000000000000001.hadbp",
                vec![0xDE, 0xAD, 0xBE, 0xEF],
            )
            .await;

        let tmp = NamedTempFile::new().unwrap();
        let result =
            pull_incremental(&store, "test/", "mydb", tmp.path(), 0, 0).await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_pull_stale_lineage() {
        let store = InMemoryObjectStore::new();
        let leader1_chain = build_chain(3);
        upload_chain(&store, "test/", "mydb", &leader1_chain).await;

        // Stale segment from a different leader with wrong prev_checksum
        let stale_seg = segment::new_segment(4, 999999, vec![make_block(10, 0xFF, 32)]);
        storage::upload_segment(&store, "test/", "mydb", &stale_seg)
            .await
            .expect("upload should succeed");

        let tmp = NamedTempFile::new().unwrap();
        let (seq, checksum) =
            pull_incremental(&store, "test/", "mydb", tmp.path(), 0, 0)
                .await
                .expect("pull should succeed");

        assert_eq!(seq, 3);
        assert_eq!(checksum, leader1_chain[2].checksum);
    }

    #[tokio::test]
    async fn test_pull_creates_file() {
        let store = InMemoryObjectStore::new();
        let chain = build_chain(1);
        upload_chain(&store, "test/", "mydb", &chain).await;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("brand_new.duckdb");
        assert!(!path.exists());

        let (seq, _) =
            pull_incremental(&store, "test/", "mydb", &path, 0, 0)
                .await
                .expect("pull should succeed");

        assert_eq!(seq, 1);
        assert!(path.exists());
    }

    #[tokio::test]
    async fn test_pull_many_segments() {
        let store = InMemoryObjectStore::new();
        let chain = build_chain(20);
        upload_chain(&store, "test/", "mydb", &chain).await;

        let tmp = NamedTempFile::new().unwrap();
        let (seq, checksum) =
            pull_incremental(&store, "test/", "mydb", tmp.path(), 0, 0)
                .await
                .expect("pull should succeed");

        assert_eq!(seq, 20);
        assert_eq!(checksum, chain[19].checksum);
    }
}
