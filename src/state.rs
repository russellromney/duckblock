use std::path::PathBuf;

/// Tracks replication state for a single database.
#[derive(Debug, Clone)]
pub struct SyncState {
    pub db_name: String,
    pub db_path: PathBuf,
    pub current_seq: u64,
    pub last_checksum: u64,
}

impl SyncState {
    pub fn new(db_name: &str, db_path: PathBuf) -> Self {
        Self {
            db_name: db_name.to_string(),
            db_path,
            current_seq: 0,
            last_checksum: 0,
        }
    }
}
