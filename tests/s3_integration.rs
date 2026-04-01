//! Integration tests against real S3 (Tigris).
//!
//! Run with: soup run -p duckblock -e development -- cargo test --test s3_integration

use std::time::{SystemTime, UNIX_EPOCH};

use duckblock::segment::{self, PageEntry, PageId, BLOCK_SIZE};
use duckblock::{pull, storage};
use hadb_io::{ObjectStore, S3Backend};

fn require_s3_env() {
    if std::env::var("S3_TEST_BUCKET").is_err() {
        panic!(
            "S3_TEST_BUCKET not set. Run with: soup run -p duckblock -e development -- cargo test --test s3_integration"
        );
    }
}

fn test_prefix() -> String {
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("time should be after epoch")
        .as_nanos();
    format!("duckblock-test/{}/", ts)
}

async fn make_backend() -> (S3Backend, String) {
    let bucket = std::env::var("S3_TEST_BUCKET").expect("S3_TEST_BUCKET required");
    let endpoint = std::env::var("AWS_ENDPOINT_URL").ok();
    let backend = S3Backend::from_env(bucket.clone(), endpoint.as_deref())
        .await
        .expect("failed to create S3Backend");
    (backend, bucket)
}

fn make_block(id: u64, fill: u8, len: usize) -> PageEntry {
    PageEntry {
        page_id: PageId::U64(id),
        data: vec![fill; len],
    }
}

async fn cleanup(store: &dyn ObjectStore, prefix: &str) {
    let keys = store.list_objects(prefix).await.unwrap_or_default();
    if !keys.is_empty() {
        let _ = store.delete_objects(&keys).await;
    }
}

#[tokio::test]
async fn test_s3_upload_download_roundtrip() {
    require_s3_env();
    let (store, _) = make_backend().await;
    let prefix = test_prefix();

    let seg = segment::new_segment(1, 0, vec![make_block(0, 0xAA, 64), make_block(1, 0xBB, 128)]);
    storage::upload_segment(&store, &prefix, "roundtrip_db", &seg).await.expect("upload failed");

    let key = storage::format_key(&prefix, "roundtrip_db", storage::GENERATION_INCREMENTAL, 1, storage::ChangesetKind::Physical);
    let downloaded = storage::download_segment(&store, &key).await.expect("download failed");
    assert_eq!(seg, downloaded);

    cleanup(&store, &prefix).await;
}

#[tokio::test]
async fn test_s3_discover_segments() {
    require_s3_env();
    let (store, _) = make_backend().await;
    let prefix = test_prefix();

    let mut prev_cs = 0u64;
    for seq in 1..=5 {
        let seg = segment::new_segment(seq, prev_cs, vec![make_block(seq - 1, seq as u8, 64)]);
        prev_cs = seg.checksum;
        storage::upload_segment(&store, &prefix, "discover_db", &seg).await.expect("upload failed");
    }

    let all = storage::discover_segments_after(&store, &prefix, "discover_db", 0).await.expect("discover failed");
    assert_eq!(all.len(), 5);

    let partial = storage::discover_segments_after(&store, &prefix, "discover_db", 3).await.expect("discover failed");
    assert_eq!(partial.len(), 2);

    let empty = storage::discover_segments_after(&store, &prefix, "discover_db", 5).await.expect("discover failed");
    assert!(empty.is_empty());

    cleanup(&store, &prefix).await;
}

#[tokio::test]
async fn test_s3_snapshot_upload_discover() {
    require_s3_env();
    let (store, _) = make_backend().await;
    let prefix = test_prefix();

    assert!(storage::discover_latest_snapshot_for_db(&store, &prefix, "snapshot_db").await.expect("discover failed").is_none());

    let snap = segment::new_segment(1, 0, vec![make_block(0, 0xFF, 256)]);
    storage::upload_snapshot(&store, &prefix, "snapshot_db", &snap).await.expect("upload failed");

    tokio::time::sleep(std::time::Duration::from_secs(1)).await;

    let found = storage::discover_latest_snapshot_for_db(&store, &prefix, "snapshot_db").await.expect("discover failed");
    assert_eq!(found.expect("should find snapshot").seq, 1);

    cleanup(&store, &prefix).await;
}

#[tokio::test]
async fn test_s3_pull_incremental_e2e() {
    require_s3_env();
    let (store, _) = make_backend().await;
    let prefix = test_prefix();

    let mut prev_cs = 0u64;
    let mut last_checksum = 0u64;
    for seq in 1..=3 {
        let seg = segment::new_segment(seq, prev_cs, vec![make_block(seq - 1, seq as u8, 64)]);
        prev_cs = seg.checksum;
        last_checksum = seg.checksum;
        storage::upload_segment(&store, &prefix, "pull_db", &seg).await.expect("upload failed");
    }

    tokio::time::sleep(std::time::Duration::from_secs(1)).await;

    let dir = tempfile::tempdir().expect("tempdir failed");
    let db_path = dir.path().join("pulled.duckdb");

    let (seq, checksum) = pull::pull_incremental(&store, &prefix, "pull_db", &db_path, 0, 0)
        .await
        .expect("pull failed");

    assert_eq!(seq, 3);
    assert_eq!(checksum, last_checksum);
    assert!(db_path.exists());

    let contents = std::fs::read(&db_path).expect("read failed");
    assert_eq!(contents[0], 1);
    let off1 = BLOCK_SIZE as usize;
    assert_eq!(contents[off1], 2);

    let (seq2, checksum2) =
        pull::pull_incremental(&store, &prefix, "pull_db", &db_path, seq, checksum)
            .await
            .expect("second pull failed");
    assert_eq!(seq2, 3);
    assert_eq!(checksum2, last_checksum);

    cleanup(&store, &prefix).await;
}

#[tokio::test]
async fn test_s3_database_isolation() {
    require_s3_env();
    let (store, _) = make_backend().await;
    let prefix = test_prefix();

    let seg_a = segment::new_segment(1, 0, vec![make_block(0, 0xAA, 32)]);
    storage::upload_segment(&store, &prefix, "db_a", &seg_a).await.expect("upload failed");

    let seg_b = segment::new_segment(1, 0, vec![make_block(0, 0xBB, 32)]);
    storage::upload_segment(&store, &prefix, "db_b", &seg_b).await.expect("upload failed");

    let results = storage::discover_segments_after(&store, &prefix, "db_a", 0).await.expect("discover failed");
    assert_eq!(results.len(), 1);
    let downloaded = storage::download_segment(&store, &results[0].key).await.expect("download failed");
    assert_eq!(downloaded.pages[0].data[0], 0xAA);

    cleanup(&store, &prefix).await;
}

#[tokio::test]
async fn test_s3_large_segment() {
    require_s3_env();
    let (store, _) = make_backend().await;
    let prefix = test_prefix();

    let blocks: Vec<PageEntry> = (0..10)
        .map(|i| make_block(i, (i % 256) as u8, BLOCK_SIZE as usize))
        .collect();
    let seg = segment::new_segment(1, 0, blocks);

    storage::upload_segment(&store, &prefix, "large_db", &seg).await.expect("upload failed");

    let key = storage::format_key(&prefix, "large_db", storage::GENERATION_INCREMENTAL, 1, storage::ChangesetKind::Physical);
    let downloaded = storage::download_segment(&store, &key).await.expect("download failed");
    assert_eq!(downloaded.pages.len(), 10);
    assert_eq!(downloaded.pages[0].data.len(), BLOCK_SIZE as usize);

    cleanup(&store, &prefix).await;
}
