use super::error::InitError;
use memmap2::MmapMut;
use std::{
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    fs::{self, File, OpenOptions},
    io::AsyncWriteExt,
};

// A segment is the unit of storage and deletion for a topic. It is the set of
// three files that share the same numeric stem `<number>`:
//
// - `<number>.log`       — the messages themselves, written back-to-back with no
//                          separators or length prefixes. Messages are located
//                          purely through the index.
// - `<number>.index`     — a memory-mapped sequence of fixed-size (u64) entries.
//                          The i-th entry is the byte offset at which the i-th
//                          message starts within `<number>.log`. The absolute
//                          topic offset of that message is `<number> + i`.
// - `<number>.timestamps`— two u64 UNIX timestamps: the creation time of the
//                          first message in the segment and the creation time of
//                          the last message in the segment. These drive the
//                          expiration system.
//
// The numeric stem `<number>` is the base offset of the segment: the topic offset
// of its first message.

// Topic-wide limits. Individual topics are not configurable yet, so these are
// shared constants for every topic.
pub const MAX_TOPIC_SIZE: u64 = 1 << 30;
// A new segment is started once the current one reaches half the topic size.
pub const MAX_SEGMENT_SIZE: u64 = MAX_TOPIC_SIZE / 2;
// A message is considered expired once it has lived this long.
pub const MESSAGE_EXPIRATION: Duration = Duration::from_secs(7 * 24 * 60 * 60);
// Each index entry is a single u64 byte offset.
pub const INDEX_ENTRY_SIZE: usize = 8;
// Each one of 2 timestamp entries is a UNIX timestamp represented by u64
pub const TIMESTAMP_ENTRY_SIZE: usize = 8;

#[derive(Debug)]
pub struct Segment {
    /// Topic offset of the first message in this segment (the file stem).
    pub base_offset: u32,
    /// Number of bytes written to the `.log` file.
    pub size: u64,
    /// Number of messages stored in this segment.
    pub entry_count: usize,
    /// Creation time of the first message in the segment.
    pub created_at: SystemTime,
    /// Creation time of the last message in the segment.
    pub updated_at: SystemTime,
    pub log_file: File,
    /// Backing file of the memory map. Kept open so the map can be re-created
    /// (and the file resized) when the index needs to grow.
    pub index_file: File,
    /// The memory-mapped index. `Option` so the map can be dropped and rebuilt
    /// when growing; it is always `Some` outside of `ensure_index_capacity`.
    pub index: Option<MmapMut>,
    pub timestamps_file: File,
}

pub async fn create(
    directory: &Path,
    base_offset: u32,
    now: SystemTime,
) -> Result<Segment, std::io::Error> {
    let stem = base_offset.to_string();
    let timestamp = now.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();

    // A brand-new segment has exactly one message so far (the one that triggered
    // its creation), so both creation and update time are the current time.
    let mut timestamps = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(directory.join(format!("{stem}.timestamps")))
        .await?;
    timestamps.write_all(&timestamp.to_be_bytes()).await?;
    timestamps.write_all(&timestamp.to_be_bytes()).await?;
    timestamps.sync_data().await?;

    let log = OpenOptions::new()
        .create(true)
        .read(true)
        .append(true)
        .open(directory.join(format!("{stem}.log")))
        .await?;
    let index_file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(directory.join(format!("{stem}.index")))
        .await?;
    // The index is memory-mapped, and mapping an empty file is not allowed, so
    // pre-size it to one entry. The first real write overwrites this slot.
    index_file.set_len(INDEX_ENTRY_SIZE as u64).await?;
    let index = unsafe { MmapMut::map_mut(&index_file)? };
    Ok(Segment {
        base_offset,
        size: 0,
        entry_count: 0,
        created_at: now,
        updated_at: now,
        log_file: log,
        index_file,
        index: Some(index),
        timestamps_file: timestamps,
    })
}

impl Segment {
    /// Grows the memory-mapped index so that it can hold at least `needed` entries.
    ///
    /// A memory map is fixed to the file's length at creation time, so growing
    /// requires dropping the map, resizing the file, and mapping it again.
    pub async fn ensure_index_capacity(&mut self, needed: usize) -> std::io::Result<()> {
        let capacity = self.index.as_ref().unwrap().len() / INDEX_ENTRY_SIZE;
        if needed <= capacity {
            return Ok(());
        }
        // Persist any pending writes before dropping the map.
        self.index.as_ref().unwrap().flush()?;
        let _ = self.index.take();
        self.index_file
            .set_len((needed * INDEX_ENTRY_SIZE) as u64)
            .await?;
        self.index = Some(unsafe { MmapMut::map_mut(&self.index_file)? });
        Ok(())
    }

    /// Whether the first message in the segment is expired.
    pub fn is_first_expired(&self, now: SystemTime) -> bool {
        now.duration_since(self.created_at).unwrap_or_default() >= MESSAGE_EXPIRATION
    }

    /// Whether the last message in the segment is expired.
    pub fn is_last_expired(&self, now: SystemTime) -> bool {
        now.duration_since(self.updated_at).unwrap_or_default() >= MESSAGE_EXPIRATION
    }
}

/// Rebuilds the in-memory representation of a topic's segments from disk.
///
/// Segments are discovered by scanning for `*.log` files (each segment has one),
/// sorted by their numeric stem so they appear in offset order. Each segment is
/// then opened and its index and timestamps are read back.
pub async fn load_from_fs(
    directory: PathBuf,
    name: String,
) -> Result<Vec<Segment>, InitError> {
    // Collect the numeric stems of every segment by looking for `.log` files.
    let mut bases = Vec::new();
    let mut entries = fs::read_dir(&directory).await.map_err(InitError::Io)?;
    while let Some(entry) = entries.next_entry().await.map_err(InitError::Io)? {
        if entry.path().extension().and_then(|x| x.to_str()) == Some("log") {
            bases.push(
                entry
                    .path()
                    .file_stem()
                    .and_then(|x| x.to_str())
                    .ok_or_else(|| InitError::CorruptTopic(name.clone()))?
                    .parse::<u32>()
                    .map_err(|_| InitError::CorruptTopic(name.clone()))?,
            );
        }
    }
    bases.sort_unstable();
    let mut result = Vec::new();
    for base in bases {
        let stem = base.to_string();
        // Read the two timestamps: creation (first message) and update (last message).
        let file_timestamps_bytes = fs::read(directory.join(format!("{stem}.timestamps")))
            .await
            .map_err(InitError::Io)?;
        if file_timestamps_bytes.len() != 2 * TIMESTAMP_ENTRY_SIZE {
            return Err(InitError::CorruptTopic(name.clone()));
        }
        let created_at = u64::from_be_bytes(file_timestamps_bytes[..8].try_into().unwrap());
        let updated_at = u64::from_be_bytes(file_timestamps_bytes[8..].try_into().unwrap());

        let log_file = OpenOptions::new()
            .read(true)
            .write(true)
            .append(true)
            .open(directory.join(format!("{stem}.log")))
            .await
            .map_err(InitError::Io)?;
        let index_file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(directory.join(format!("{stem}.index")))
            .await
            .map_err(InitError::Io)?;
        let log_file_size = log_file.metadata().await.map_err(InitError::Io)?.len();
        let index_file_size = index_file.metadata().await.map_err(InitError::Io)?.len();
        // The index grows exactly to the number of entries, so the entry count is
        // the file length divided by the entry size. An empty segment has an empty
        // log, which lets us distinguish it from a segment with a single entry
        // (whose index is pre-sized to one slot due to mmap usage even though it holds one entry).
        let entry_count = if log_file_size == 0 {
            0
        } else {
            (index_file_size / INDEX_ENTRY_SIZE as u64) as usize
        };
        // An empty segment has a zero-length index file; give it one slot so it
        // can be mapped (mapping an empty file is not allowed).
        if index_file_size == 0 {
            index_file
                .set_len(INDEX_ENTRY_SIZE as u64)
                .await
                .map_err(InitError::Io)?;
        }
        let index_mmap = unsafe { MmapMut::map_mut(&index_file) }.map_err(InitError::Io)?;

        // Sanity check: the last message's start offset must lie within the log.
        if entry_count > 0 {
            let last_message_position_in_log = u64::from_be_bytes(
                index_mmap[(entry_count - 1) * INDEX_ENTRY_SIZE..entry_count * INDEX_ENTRY_SIZE]
                    .try_into()
                    .unwrap(),
            );
            if last_message_position_in_log > log_file_size {
                return Err(InitError::CorruptTopic(name));
            }
        }

        let timestamps = OpenOptions::new()
            .read(true)
            .write(true)
            .open(directory.join(format!("{stem}.timestamps")))
            .await
            .map_err(InitError::Io)?;

        result.push(Segment {
            base_offset: base,
            size: log_file_size,
            entry_count,
            created_at: UNIX_EPOCH + Duration::from_secs(created_at),
            updated_at: UNIX_EPOCH + Duration::from_secs(updated_at),
            log_file,
            index_file,
            index: Some(index_mmap),
            timestamps_file: timestamps,
        });
    }
    Ok(result)
}
