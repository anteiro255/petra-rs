use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::PathBuf;
use tokio::fs;

/// A single entry in the replicated log.
///
/// Each entry is a serialized client request. The Raft protocol only requires
/// that entries be opaque bytes; the broker interprets them as protocol
/// requests when it applies them to the local storage. The `term` is the term
/// in which the entry was received by the leader.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogEntry {
    pub term: u64,
    pub data: Vec<u8>,
}

/// The broker's replicated log.
///
/// Entries are indexed by their position (1-based) in the log. Index 0 is a
/// sentinel that never holds a real entry, so `last_index()` returns 0 for an
/// empty log and `last_term()` returns 0 for an empty log.
#[derive(Debug, Clone)]
pub struct Log {
    entries: Vec<LogEntry>,
}

impl Log {
    pub fn new() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    /// The index of the last entry, or 0 if the log is empty.
    pub fn last_index(&self) -> u64 {
        self.entries.len() as u64
    }

    /// The term of the last entry, or 0 if the log is empty.
    pub fn last_term(&self) -> u64 {
        self.entries.last().map(|entry| entry.term).unwrap_or(0)
    }

    /// The term of the entry at `index`, or 0 if `index` is 0 or out of range.
    pub fn term_at(&self, index: u64) -> u64 {
        if index == 0 {
            return 0;
        }
        self.entries
            .get(index as usize - 1)
            .map(|entry| entry.term)
            .unwrap_or(0)
    }

    /// Appends `entry` at the end of the log.
    pub fn push(&mut self, entry: LogEntry) {
        self.entries.push(entry);
    }

    /// Truncates the log so it ends at `index` (inclusive). Entries after
    /// `index` are removed. If `index` is greater than or equal to the current
    /// length, nothing is removed.
    pub fn truncate(&mut self, index: u64) {
        if (index as usize) < self.entries.len() {
            self.entries.truncate(index as usize);
        }
    }

    /// Returns the entries from `start` (inclusive) to the end of the log.
    pub fn from(&self, start: u64) -> &[LogEntry] {
        self.entries.get(start as usize - 1..).unwrap_or(&[])
    }

    /// Returns the entry at `index`, if it exists.
    pub fn get(&self, index: u64) -> Option<&LogEntry> {
        self.entries.get(index as usize - 1)
    }

    /// The number of entries in the log.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

impl Default for Log {
    fn default() -> Self {
        Self::new()
    }
}

/// Persists the replicated log to disk as a single bincode file.
///
/// The log is stored at `<storage_path>/raft/log`. On startup the log is read
/// back so a node can resume replication from where it left off.
pub async fn save(log: &Log, path: &PathBuf) -> std::io::Result<()> {
    let bytes = bincode::serialize(&log.entries).map_err(std::io::Error::other)?;
    fs::write(path, bytes).await
}

/// Loads the replicated log from disk, returning an empty log if the file does
/// not exist yet.
pub async fn load(path: &PathBuf) -> std::io::Result<Log> {
    let bytes = match fs::read(path).await {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Log::new()),
        Err(error) => return Err(error),
    };
    let entries: Vec<LogEntry> = bincode::deserialize(&bytes).map_err(std::io::Error::other)?;
    Ok(Log { entries })
}

/// A snapshot of the applied state, used to speed up catching up a slow
/// follower. The broker currently keeps the full log, so snapshots are not yet
/// produced; this type documents the intended shape and is reserved for future
/// use.
#[allow(dead_code)]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Snapshot {
    pub last_included_index: u64,
    pub last_included_term: u64,
    pub state: HashMap<String, Vec<u8>>,
}
