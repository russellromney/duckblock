//! DuckDB segment storage.
//!
//! Re-exports hadb-changeset storage with physical changeset kind.

pub use hadb_changeset::storage::{
    ChangesetKind, DiscoveredChangeset, GENERATION_INCREMENTAL, GENERATION_SNAPSHOT,
    format_key, download_physical, discover_latest_snapshot,
};

use anyhow::Result;
use hadb_io::ObjectStore;

use crate::segment::Segment;

/// Upload a DuckDB segment as an incremental.
pub async fn upload_segment(
    storage: &dyn ObjectStore,
    prefix: &str,
    db_name: &str,
    seg: &Segment,
) -> Result<()> {
    hadb_changeset::storage::upload_physical(storage, prefix, db_name, seg).await
}

/// Upload a DuckDB segment as a snapshot.
pub async fn upload_snapshot(
    storage: &dyn ObjectStore,
    prefix: &str,
    db_name: &str,
    seg: &Segment,
) -> Result<()> {
    hadb_changeset::storage::upload_physical_snapshot(storage, prefix, db_name, seg).await
}

/// Download a segment by key.
pub async fn download_segment(storage: &dyn ObjectStore, key: &str) -> Result<Segment> {
    hadb_changeset::storage::download_physical(storage, key).await
}

/// Discover incremental segments after a given seq.
pub async fn discover_segments_after(
    storage: &dyn ObjectStore,
    prefix: &str,
    db_name: &str,
    after_seq: u64,
) -> Result<Vec<DiscoveredChangeset>> {
    hadb_changeset::storage::discover_after(storage, prefix, db_name, after_seq, ChangesetKind::Physical).await
}

/// Discover the latest snapshot.
pub async fn discover_latest_snapshot_for_db(
    storage: &dyn ObjectStore,
    prefix: &str,
    db_name: &str,
) -> Result<Option<DiscoveredChangeset>> {
    hadb_changeset::storage::discover_latest_snapshot(storage, prefix, db_name, ChangesetKind::Physical).await
}
