use super::{
    error,
    segment::{self, Segment},
};
use crate::app::server::protocol::{Response, ResponseError, ResponseOK};
use std::{
    path::PathBuf,
    time::{Duration, SystemTime},
};
use tokio::{
    fs,
    io::{AsyncSeekExt, AsyncWriteExt},
};

#[derive(Debug)]
pub struct Topic {
    pub directory: PathBuf,
    /// All segments of this topic, ordered from oldest (lowest base offset) to
    /// newest. The last element is the segment currently being written to.
    pub segments: Vec<Segment>,
    /// The topic offset that the next appended message will receive.
    pub next_offset: u32,
    pub metadata: TopicMetadata,
}

/// Metadata describing a topic's configuration.
///
/// Stored as a binary file named `<topic_name>` under `topics_meta/` and
/// returned by the `GetTopicMeta` request. The on-disk / wire layout is:
/// `u32 topic_name_size`, `topic_name`, `u32 segment_max_size`, `u32 max_size`,
/// `u32 retention_message_time`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicMetadata {
    pub topic_name: String,
    /// Max size of a segment in bytes.
    pub segment_max_size: u32,
    /// Max size of the topic in bytes.
    pub max_size: u32,
    /// Retention time of messages in seconds.
    pub retention_message_time: u32,
}

impl TopicMetadata {
    /// Serializes the metadata into the on-disk / wire format.
    pub fn to_bytes(&self) -> Result<Vec<u8>, std::io::Error> {
        let topic_name_size = u32::try_from(self.topic_name.len())
            .map_err(|_| std::io::Error::other("topic name is too long"))?;
        let mut bytes = Vec::with_capacity(4 + self.topic_name.len() + 12);
        bytes.extend_from_slice(&topic_name_size.to_be_bytes());
        bytes.extend_from_slice(self.topic_name.as_bytes());
        bytes.extend_from_slice(&self.segment_max_size.to_be_bytes());
        bytes.extend_from_slice(&self.max_size.to_be_bytes());
        bytes.extend_from_slice(&self.retention_message_time.to_be_bytes());
        Ok(bytes)
    }

    /// Parses metadata from the on-disk / wire format.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, std::io::Error> {
        if bytes.len() < 4 {
            return Err(std::io::Error::other("topic metadata is truncated"));
        }
        let topic_name_size = u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize;
        let topic_name_start: usize = 4;
        let topic_name_end = topic_name_start
            .checked_add(topic_name_size)
            .ok_or_else(|| std::io::Error::other("topic metadata size overflow"))?;
        let topic_name_bytes = bytes
            .get(topic_name_start..topic_name_end)
            .ok_or_else(|| std::io::Error::other("topic metadata is truncated"))?;
        let topic_name = std::str::from_utf8(topic_name_bytes)
            .map_err(|_| std::io::Error::other("topic name is not valid UTF-8"))?
            .to_owned();
        let mut offset = topic_name_end;
        let read_u32 = |offset: &mut usize| -> Result<u32, std::io::Error> {
            let value = bytes
                .get(*offset..*offset + 4)
                .ok_or_else(|| std::io::Error::other("topic metadata is truncated"))?;
            *offset += 4;
            Ok(u32::from_be_bytes(value.try_into().unwrap()))
        };
        let segment_max_size = read_u32(&mut offset)?;
        let max_size = read_u32(&mut offset)?;
        let retention_message_time = read_u32(&mut offset)?;
        if offset != bytes.len() {
            return Err(std::io::Error::other("topic metadata has trailing bytes"));
        }
        Ok(Self {
            topic_name,
            segment_max_size,
            max_size,
            retention_message_time,
        })
    }
}

impl Topic {
    /// Reopens a topic from disk, restoring its segments, the next offset, and
    /// its metadata (read from the `topics_meta/` file). The topic name is
    /// derived from the data directory's file name.
    pub async fn open(
        directory: PathBuf,
        metadata_path: PathBuf,
    ) -> Result<Self, error::InitError> {
        let name = directory
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| error::InitError::CorruptTopic(directory.display().to_string()))?
            .to_owned();
        let segments = segment::load_from_fs(directory.clone(), name.clone()).await?;
        // The next offset is one past the last message of the newest segment:
        // base offset of the last segment plus the number of messages in it.
        let next_offset = segments
            .last()
            .map(|segment| {
                segment
                    .base_offset
                    .saturating_add(segment.entry_count as u32)
            })
            .unwrap_or(0);
        let metadata_bytes = fs::read(&metadata_path)
            .await
            .map_err(error::InitError::Io)?;
        let metadata = TopicMetadata::from_bytes(&metadata_bytes)
            .map_err(|_| error::InitError::CorruptTopic(name))?;
        Ok(Self {
            directory,
            segments,
            next_offset,
            metadata,
        })
    }

    /// The topic's retention time as a `Duration`.
    fn retention(&self) -> Duration {
        Duration::from_secs(self.metadata.retention_message_time as u64)
    }

    /// Appends a message to the topic, creating a new segment and deleting old
    /// ones as needed.
    pub async fn append(&mut self, payload: &[u8]) -> Response {
        let now = SystemTime::now();
        // Start a new segment when there is none yet, when the first message of
        // the current segment has expired, or when the current segment has grown
        // to the maximum segment size.
        if self.segments.is_empty()
            || self
                .segments
                .last()
                .unwrap()
                .is_first_expired(now, self.retention())
            || self.segments.last().unwrap().size + payload.len() as u64
                > self.metadata.segment_max_size as u64
        {
            let segment = segment::create(&self.directory, self.next_offset, now)
                .await
                .map_err(internal_io)?;
            self.segments.push(segment);
        }
        let offset = self.next_offset;
        if offset == u32::MAX {
            tracing::error!("topic offset space is exhausted");
            return Err(ResponseError::Internal);
        }
        let current_segment = self.segments.last_mut().unwrap();
        // The message will be placed at the current end of the log.
        let new_message_position = current_segment.size;
        // Make sure the index has a slot for the new entry before writing.
        current_segment
            .ensure_index_capacity(current_segment.entry_count + 1)
            .await
            .map_err(internal_io)?;
        // Messages are written back-to-back with no separators; the index entry
        // records where this one starts.
        current_segment
            .log_file
            .write_all(payload)
            .await
            .map_err(internal_io)?;
        // Record the start offset of this message in the index.
        current_segment.index.as_mut().unwrap()[current_segment.entry_count
            * segment::INDEX_ENTRY_SIZE
            ..(current_segment.entry_count + 1) * segment::INDEX_ENTRY_SIZE]
            .copy_from_slice(&new_message_position.to_be_bytes());
        current_segment.entry_count += 1;
        current_segment.size += payload.len() as u64;
        // This message is now the last one in the segment, so refresh update time.
        current_segment.updated_at = now;
        // Persist the log and the memory-mapped index to disk.
        current_segment
            .log_file
            .sync_data()
            .await
            .map_err(internal_io)?;
        current_segment
            .index
            .as_ref()
            .unwrap()
            .flush()
            .map_err(internal_io)?;
        // Persist the new update time: seek past the creation time (first 8
        // bytes) and overwrite the update time field.
        current_segment
            .timestamps_file
            .seek(std::io::SeekFrom::Start(8))
            .await
            .map_err(internal_io)?;
        current_segment
            .timestamps_file
            .write_all(
                &now.duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs()
                    .to_be_bytes(),
            )
            .await
            .map_err(internal_io)?;
        current_segment
            .timestamps_file
            .sync_data()
            .await
            .map_err(internal_io)?;
        self.next_offset += 1;
        self.delete_old().await.map_err(internal_io)?;
        Ok(ResponseOK::Put)
    }

    /// Deletes the oldest segments until none of the deletion conditions hold.
    ///
    /// A segment is deleted when its last message has expired, or when the total
    /// size of the topic has reached the maximum topic size. The newest segment
    /// is never deleted (hence the `len() > 1` guard).
    async fn delete_old(&mut self) -> Result<(), std::io::Error> {
        while self.segments.len() > 1
            && (self.segments[0].is_last_expired(SystemTime::now(), self.retention())
                || self.segments.iter().map(|s| s.size).sum::<u64>()
                    >= self.metadata.max_size as u64)
        {
            let old = self.segments.remove(0);
            let stem = old.base_offset.to_string();
            // Drop the open handles before unlinking so the files can be removed
            // on platforms that lock open files.
            drop(old.log_file);
            drop(old.index_file);
            drop(old.index);
            drop(old.timestamps_file);
            fs::remove_file(self.directory.join(format!("{stem}.log"))).await?;
            fs::remove_file(self.directory.join(format!("{stem}.index"))).await?;
            fs::remove_file(self.directory.join(format!("{stem}.timestamps"))).await?;
        }
        Ok(())
    }
}

/// Logs an unexpected internal I/O error and collapses it to the opaque
/// [`ResponseError::Internal`] so no internal detail leaks to the client.
fn internal_io(error: std::io::Error) -> ResponseError {
    tracing::error!(%error, "topic storage I/O failure");
    ResponseError::Internal
}
