use super::{
    error,
    segment::{self, Segment},
};
use std::{path::PathBuf, time::SystemTime};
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
}

impl Topic {
    /// Reopens a topic from disk, restoring its segments and the next offset.
    pub async fn open(directory: PathBuf, name: String) -> Result<Self, error::InitError> {
        let segments = segment::load_from_fs(directory.clone(), name).await?;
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
        Ok(Self {
            directory,
            segments,
            next_offset,
        })
    }

    /// Appends a message to the topic, creating a new segment and deleting old
    /// ones as needed.
    pub async fn append(&mut self, payload: &[u8]) -> Result<(), error::PutError> {
        let now = SystemTime::now();
        // Start a new segment when there is none yet, when the first message of
        // the current segment has expired, or when the current segment has grown
        // to the maximum segment size.
        if self.segments.is_empty()
            || self.segments.last().unwrap().is_first_expired(now)
            || self.segments.last().unwrap().size + payload.len() as u64 > segment::MAX_SEGMENT_SIZE
        {
            self.segments.push(
                segment::create(&self.directory, self.next_offset, now)
                    .await
                    .map_err(error::PutError::Io)?,
            );
        }
        let offset = self.next_offset;
        if offset == u32::MAX {
            return Err(error::PutError::OffsetExhausted);
        }
        let current_segment = self.segments.last_mut().unwrap();
        // The message will be placed at the current end of the log.
        let new_message_position = current_segment.size;
        // Make sure the index has a slot for the new entry before writing.
        current_segment
            .ensure_index_capacity(current_segment.entry_count + 1)
            .await
            .map_err(error::PutError::Io)?;
        // Messages are written back-to-back with no separators; the index entry
        // records where this one starts.
        current_segment
            .log_file
            .write_all(payload)
            .await
            .map_err(error::PutError::Io)?;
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
            .map_err(error::PutError::Io)?;
        current_segment
            .index
            .as_ref()
            .unwrap()
            .flush()
            .map_err(error::PutError::Io)?;
        // Persist the new update time: seek past the creation time (first 8
        // bytes) and overwrite the update time field.
        current_segment
            .timestamps_file
            .seek(std::io::SeekFrom::Start(8))
            .await
            .map_err(error::PutError::Io)?;
        current_segment
            .timestamps_file
            .write_all(
                &now.duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs()
                    .to_be_bytes(),
            )
            .await
            .map_err(error::PutError::Io)?;
        current_segment
            .timestamps_file
            .sync_data()
            .await
            .map_err(error::PutError::Io)?;
        self.next_offset += 1;
        self.delete_old().await.map_err(error::PutError::Io)
    }

    /// Deletes the oldest segments until none of the deletion conditions hold.
    ///
    /// A segment is deleted when its last message has expired, or when the total
    /// size of the topic has reached the maximum topic size. The newest segment
    /// is never deleted (hence the `len() > 1` guard).
    async fn delete_old(&mut self) -> Result<(), std::io::Error> {
        while self.segments.len() > 1
            && (self.segments[0].is_last_expired(SystemTime::now())
                || self.segments.iter().map(|s| s.size).sum::<u64>() >= segment::MAX_TOPIC_SIZE)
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
