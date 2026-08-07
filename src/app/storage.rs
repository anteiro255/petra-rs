use crate::app::{config::StorageConfig, server::protocol};
use std::{collections::HashMap, sync::Arc};
use tokio::{
    fs,
    sync::{Mutex, RwLock},
};

pub mod error;
mod segment;
mod topic;

const DATA_DIRECTORY: &str = "data";
const TOPICS_METADATA_DIRECTORY: &str = "topics_meta";

/// The broker's on-disk store.
///
/// Each topic lives in its own directory under `data/` and is guarded by a
/// `Mutex` so that only one operation mutates a given topic at a time. The map
/// itself is behind a `RwLock` so many topics can be read concurrently.
#[derive(Debug)]
pub struct Storage {
    config: StorageConfig,
    topics: RwLock<HashMap<String, Arc<Mutex<topic::Topic>>>>,
}

impl Storage {
    /// Initializes the storage directories and reopens every topic found on disk.
    pub async fn new(config: StorageConfig) -> Result<Self, error::InitError> {
        let data = config.path.join(DATA_DIRECTORY);
        fs::create_dir_all(&data)
            .await
            .map_err(error::InitError::Io)?;
        fs::create_dir_all(config.path.join(TOPICS_METADATA_DIRECTORY))
            .await
            .map_err(error::InitError::Io)?;
        let storage = Self {
            config,
            topics: RwLock::new(HashMap::new()),
        };
        // Reopen each existing topic directory so data survives restarts.
        let mut dirs = fs::read_dir(data).await.map_err(error::InitError::Io)?;
        while let Some(entry) = dirs.next_entry().await.map_err(error::InitError::Io)? {
            if entry
                .file_type()
                .await
                .map_err(error::InitError::Io)?
                .is_dir()
            {
                let name = entry.file_name().to_string_lossy().into_owned();
                let topic = topic::Topic::open(entry.path(), name.clone()).await?;
                storage
                    .topics
                    .write()
                    .await
                    .insert(name, Arc::new(Mutex::new(topic)));
            }
        }
        Ok(storage)
    }

    pub fn config(&self) -> &StorageConfig {
        &self.config
    }

    /// Dispatches a parsed protocol request to the matching storage operation.
    pub async fn exec_req(&self, request: &protocol::Request<'_>) -> protocol::Response<'static> {
        match request {
            protocol::Request::Get { topic_name, offset } => protocol::Response::Get(
                self.get(topic_name, *offset)
                    .await
                    .map(|message| message.map(std::borrow::Cow::Owned).unwrap_or_default()),
            ),
            protocol::Request::Put {
                topic_name,
                message,
            } => protocol::Response::Put(self.put(topic_name, message).await),
        }
    }

    /// Appends a message to a topic, creating the topic on first use.
    pub async fn put(&self, topic_name: &str, payload: &[u8]) -> Result<(), error::PutError> {
        validate_topic_name(topic_name)?;
        let topic = self
            .topic(topic_name)
            .await
            .map_err(|_| error::PutError::Io(std::io::Error::other("topic creation failed")))?;
        topic.lock().await.append(payload).await
    }

    /// Reads the message at the given topic offset, if it still exists.
    pub async fn get(
        &self,
        topic_name: &str,
        offset: u32,
    ) -> Result<Option<Vec<u8>>, error::GetError> {
        let topic = match self.topics.read().await.get(topic_name).cloned() {
            Some(topic) => topic,
            None => return Ok(None),
        };
        let mut topic = topic.lock().await;
        // Find the newest segment whose base offset is at or below the requested
        // offset; that is the segment containing the message. Iterating in
        // reverse gives us the newest matching segment.
        let segment = match topic
            .segments
            .iter_mut()
            .rev()
            .find(|segment| segment.base_offset <= offset)
        {
            Some(segment) => segment,
            None => return Ok(None),
        };
        // Position of the message within the segment: its topic offset minus the
        // segment's base offset gives the index into the index file.
        let entry_index = offset - segment.base_offset;
        if entry_index as usize >= segment.entry_count {
            return Ok(None);
        }
        // The message starts where the index says it does.
        let position = u64::from_be_bytes(
            segment.index.as_ref().unwrap()[entry_index as usize * segment::INDEX_ENTRY_SIZE
                ..(entry_index as usize + 1) * segment::INDEX_ENTRY_SIZE]
                .try_into()
                .unwrap(),
        );
        // The message ends where the next message starts; the last message ends
        // at the end of the log. This is how messages are delimited without any
        // separators or length prefixes in the log.
        let end = if entry_index as usize + 1 < segment.entry_count {
            u64::from_be_bytes(
                segment.index.as_ref().unwrap()[(entry_index as usize + 1)
                    * segment::INDEX_ENTRY_SIZE
                    ..(entry_index as usize + 2) * segment::INDEX_ENTRY_SIZE]
                    .try_into()
                    .unwrap(),
            )
        } else {
            segment.size
        };
        use tokio::io::{AsyncReadExt, AsyncSeekExt};
        segment
            .log_file
            .seek(std::io::SeekFrom::Start(position))
            .await
            .map_err(error::GetError::Io)?;
        let mut message = vec![0; (end - position) as usize];
        segment
            .log_file
            .read_exact(&mut message)
            .await
            .map_err(error::GetError::Io)?;
        Ok(Some(message))
    }

    /// Returns the topic with the given name, creating it (and its directory) if
    /// it does not exist yet.
    ///
    /// The read lock is taken first as the common case; if the topic is missing
    /// the write lock is acquired to create it. The existence is re-checked under
    /// the write lock to avoid racing two concurrent creations.
    async fn topic(&self, name: &str) -> Result<Arc<Mutex<topic::Topic>>, std::io::Error> {
        if let Some(topic) = self.topics.read().await.get(name).cloned() {
            return Ok(topic);
        }
        let mut topics = self.topics.write().await;
        if let Some(topic) = topics.get(name).cloned() {
            return Ok(topic);
        }
        let directory = self.config.path.join(DATA_DIRECTORY).join(name);
        fs::create_dir_all(&directory).await?;
        let topic = Arc::new(Mutex::new(topic::Topic {
            directory,
            segments: Vec::new(),
            next_offset: 0,
        }));
        topics.insert(name.to_owned(), Arc::clone(&topic));
        Ok(topic)
    }
}

/// Rejects topic names that would escape the data directory or be ambiguous.
fn validate_topic_name(name: &str) -> Result<(), error::PutError> {
    if name.is_empty() || name == "." || name == ".." || name.contains('/') || name.contains('\\') {
        Err(error::PutError::InvalidTopicName)
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn persists_segmented_topic_across_reopen() {
        let path = std::env::temp_dir().join(format!("petra-segments-{}", std::process::id()));
        let _ = fs::remove_dir_all(&path).await;
        let config = StorageConfig { path: path.clone() };
        let storage = Storage::new(config.clone()).await.unwrap();
        storage.put("events", b"one").await.unwrap();
        storage.put("events", b"two").await.unwrap();
        drop(storage);
        let topic_path = path.join(DATA_DIRECTORY).join("events");
        assert!(fs::try_exists(topic_path.join("0.log")).await.unwrap());
        assert!(fs::try_exists(topic_path.join("0.index")).await.unwrap());
        assert!(
            fs::try_exists(topic_path.join("0.timestamps"))
                .await
                .unwrap()
        );
        let storage = Storage::new(config).await.unwrap();
        assert_eq!(
            storage.get("events", 0).await.unwrap(),
            Some(b"one".to_vec())
        );
        assert_eq!(
            storage.get("events", 1).await.unwrap(),
            Some(b"two".to_vec())
        );
        let _ = fs::remove_dir_all(path).await;
    }
}
