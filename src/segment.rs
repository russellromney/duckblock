//! DuckDB block segment types.
//!
//! Re-exports hadb-changeset physical types with DuckDB-specific defaults
//! (u64 page IDs, 256KB block size).

pub use hadb_changeset::physical::{
    PageEntry, PageId, PageIdSize, PhysicalChangeset as Segment, PhysicalHeader as SegmentHeader,
    compute_checksum, decode, encode, verify_chain,
};

/// 256KB block size, matches DuckDB's storage block size.
pub const BLOCK_SIZE: u32 = 262_144;

/// DuckDB page ID size (u64).
pub const DUCKDB_PAGE_ID_SIZE: PageIdSize = PageIdSize::U64;

/// Create a new DuckDB segment with u64 page IDs and 256KB block size.
pub fn new_segment(seq: u64, prev_checksum: u64, blocks: Vec<PageEntry>) -> Segment {
    Segment::new(seq, prev_checksum, DUCKDB_PAGE_ID_SIZE, BLOCK_SIZE, blocks)
}

/// Convenience: create a block entry with a u64 page ID.
pub fn block(id: u64, data: Vec<u8>) -> PageEntry {
    PageEntry {
        page_id: PageId::U64(id),
        data,
    }
}
