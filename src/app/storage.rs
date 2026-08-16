use crate::app::{config::StorageConfig, server::protocol};
use std::{collections::HashMap, sync::Arc};
use tokio::{
    fs as tokio_fs,
    sync::{Mutex, RwLock},
};
use tokio_uring::fs as uring_fs;

pub mod error;
mod segment;
pub mod topic;

pub use topic::TopicMetadata;

const DATA_DIRECTORY: &str = "data";
const METADATA_DIRECTORY: &str = "metadata";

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
        uring_fs::create_dir_all(&data)
            .await
            .map_err(error::InitError::Io)?;
        let metadata_directory = config.path.join(METADATA_DIRECTORY);
        uring_fs::create_dir_all(&metadata_directory)
            .await
            .map_err(error::InitError::Io)?;
        let storage = Self {
            config,
            topics: RwLock::new(HashMap::new()),
        };
        // Reopen each existing topic directory so data survives restarts.
        // Directory listing is done with tokio's fs (tokio-uring ships no
        // read_dir); per-file operations use tokio-uring.
        let mut dirs = tokio_fs::read_dir(&data)
            .await
            .map_err(error::InitError::Io)?;
        while let Some(entry) = dirs.next_entry().await.map_err(error::InitError::Io)? {
            if entry
                .file_type()
                .await
                .map_err(error::InitError::Io)?
                .is_dir()
            {
                let topic_name = entry.file_name().to_string_lossy().into_owned();
                let topic_metadata_path = metadata_directory.join(&topic_name);
                let topic = topic::Topic::open(entry.path(), topic_metadata_path).await?;
                storage
                    .topics
                    .write()
                    .await
                    .insert(topic_name, Arc::new(Mutex::new(topic)));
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
            protocol::Request::CreateTopic {
                topic_name,
                segment_max_size,
                max_size,
                retention_message_time,
            } => protocol::Response::CreateTopic(
                self.create_topic(
                    topic_name,
                    *segment_max_size,
                    *max_size,
                    *retention_message_time,
                )
                .await,
            ),
            protocol::Request::GetTopicMeta { topic_name } => protocol::Response::GetTopicMeta(
                self.get_topic_meta(topic_name)
                    .await
                    .map(|meta| meta.unwrap_or_else(empty_topic_meta)),
            ),
            protocol::Request::DeleteTopic { topic_name } => {
                protocol::Response::DeleteTopic(self.delete_topic(topic_name).await)
            }
        }
    }

    /// Appends a message to a topic. If the topic does not exist, this is a
    /// no-op: topics are only created through `create_topic`.
    pub async fn put(&self, topic_name: &str, payload: &[u8]) -> Result<(), error::PutError> {
        if !is_valid_topic_name(topic_name) {
            return Err(error::PutError::InvalidTopicName);
        }
        let topic = match self.topics.read().await.get(topic_name).cloned() {
            Some(topic) => topic,
            None => return Ok(()),
        };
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
        let index_in_entry = offset - segment.base_offset;
        if index_in_entry as usize >= segment.entry_count {
            return Ok(None);
        }
        // Find the offset of the message via the segment index(data structure) by index(serial number) of the message
        let position = u64::from_be_bytes(
            segment.index.as_ref().unwrap()[index_in_entry as usize * segment::INDEX_ENTRY_SIZE
                ..(index_in_entry as usize + 1) * segment::INDEX_ENTRY_SIZE]
                .try_into()
                .unwrap(),
        );
        // The message ends where the next message starts; the last message ends
        // at the end of the log. This is how messages are delimited without any
        // separators or length prefixes in the log.
        let end = if index_in_entry as usize + 1 < segment.entry_count {
            u64::from_be_bytes(
                segment.index.as_ref().unwrap()[(index_in_entry as usize + 1)
                    * segment::INDEX_ENTRY_SIZE
                    ..(index_in_entry as usize + 2) * segment::INDEX_ENTRY_SIZE]
                    .try_into()
                    .unwrap(),
            )
        } else {
            segment.size
        };
        // The read is positional; `read_at` hands ownership of the buffer to
        // the kernel and returns it with `len` set to the bytes read.
        let (res, buf) = segment
            .log_file
            .read_at(vec![0u8; (end - position) as usize], position)
            .await;
        res.map_err(error::GetError::Io)?;
        Ok(Some(buf))
    }

    /// Creates a new topic with the given configuration.
    ///
    /// The topic's data directory is created under `data/` and its metadata is
    /// persisted as a file named `<topic_name>` under `metadata/`. Creating an
    /// already-existing topic is an error.
    pub async fn create_topic(
        &self,
        topic_name: &str,
        segment_max_size: u32,
        max_size: u32,
        retention_message_time: u32,
    ) -> Result<(), error::CreateTopicError> {
        if !is_valid_topic_name(topic_name) {
            return Err(error::CreateTopicError::InvalidTopicName);
        }
        let mut topics = self.topics.write().await;
        if topics.contains_key(topic_name) {
            return Err(error::CreateTopicError::TopicAlreadyExists);
        }
        let data_directory = self.config.path.join(DATA_DIRECTORY).join(topic_name);
        uring_fs::create_dir_all(&data_directory)
            .await
            .map_err(error::CreateTopicError::Io)?;
        let metadata = topic::TopicMetadata {
            topic_name: topic_name.to_owned(),
            segment_max_size,
            max_size,
            retention_message_time,
        };
        let topic = Arc::new(Mutex::new(topic::Topic {
            directory: data_directory,
            segments: Vec::new(),
            next_offset: 0,
            metadata: metadata.clone(),
        }));
        topics.insert(topic_name.to_owned(), Arc::clone(&topic));
        self.write_topic_meta(&metadata)
            .await
            .map_err(error::CreateTopicError::Io)
    }

    /// Returns the metadata of the topic with the given name, or `None` if the
    /// topic does not exist.
    pub async fn get_topic_meta(
        &self,
        topic_name: &str,
    ) -> Result<Option<topic::TopicMetadata>, error::GetTopicMetaError> {
        let path = self.config.path.join(METADATA_DIRECTORY).join(topic_name);
        let bytes = match tokio_fs::read(&path).await {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error::GetTopicMetaError::Io(error)),
        };
        topic::TopicMetadata::from_bytes(&bytes)
            .map(Some)
            .map_err(|_| error::GetTopicMetaError::CorruptMetadata(topic_name.to_owned()))
    }

    /// Deletes the topic with the given name, removing its data directory and
    /// its metadata file. If the topic does not exist, this is a no-op.
    pub async fn delete_topic(&self, topic_name: &str) -> Result<(), error::DeleteTopicError> {
        let mut topics = self.topics.write().await;
        let topic = match topics.remove(topic_name) {
            Some(topic) => topic,
            None => return Ok(()),
        };
        let mut topic = topic.lock().await;
        // Drop the open file handles before removing the directory so the files
        // can be unlinked on platforms that lock open files.
        for segment in topic.segments.drain(..) {
            drop(segment.log_file);
            drop(segment.index_file);
            drop(segment.index);
            drop(segment.timestamps_file);
        }
        // tokio-uring has no recursive directory removal; the topic directories
        // only contain regular files, so remove them individually first.
        if let Ok(mut dirs) = tokio_fs::read_dir(&topic.directory).await {
            let mut paths = Vec::new();
            while let Ok(Some(entry)) = dirs.next_entry().await {
                paths.push(entry.path());
            }
            for path in paths {
                let _ = tokio_fs::remove_file(path).await;
            }
        }
        uring_fs::remove_dir(&topic.directory)
            .await
            .map_err(error::DeleteTopicError::Io)?;
        uring_fs::remove_file(self.config.path.join(METADATA_DIRECTORY).join(topic_name))
            .await
            .map_err(error::DeleteTopicError::Io)
    }

    /// Persists the given topic metadata to its file under `metadata/`.
    async fn write_topic_meta(&self, meta: &topic::TopicMetadata) -> std::io::Result<()> {
        let path = self
            .config
            .path
            .join(METADATA_DIRECTORY)
            .join(&meta.topic_name);
        let bytes = meta.to_bytes()?;
        tokio_fs::write(path, bytes).await
    }
}

/// An empty metadata value returned for a `GetTopicMeta` request on a topic
/// that does not exist, until proper error responses are implemented.
fn empty_topic_meta() -> topic::TopicMetadata {
    topic::TopicMetadata {
        topic_name: String::new(),
        segment_max_size: 0,
        max_size: 0,
        retention_message_time: 0,
    }
}

/// Rejects topic names that would escape the data directory or be ambiguous.
fn is_valid_topic_name(name: &str) -> bool {
    // Check if empty, too long, or is just current/parent directory references
    if name.is_empty() || name == "." || name == ".." || name.len() > 255 {
        return false;
    }

    // Forbidden characters across Windows and Unix-like systems
    const FORBIDDEN_CHARS: &[char] = &['/', '\\', ':', '*', '?', '"', '<', '>', '|', '\0'];

    // Ensure it contains none of the forbidden characters
    if name.chars().any(|c| FORBIDDEN_CHARS.contains(&c)) {
        return false;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    // tokio-uring's `File` is `!Send`, so the async tests cannot use
    // `#[tokio::test]` cross-thread runtimes. The single-threaded
    // `tokio_uring::start` runtime is used instead, and the storage tests are
    // driven from a future that runs on it.

    fn temp_path(label: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!("petra-{label}-{}", std::process::id()))
    }

    #[test]
    fn persists_segmented_topic_across_reopen() {
        let path = temp_path("segments");
        std::fs::remove_dir_all(&path).ok();
        let config = StorageConfig { path: path.clone() };
        tokio_uring::start(async {
            let storage = Storage::new(config.clone()).await.unwrap();
            storage
                .create_topic("events", 1024, 4096, 3600)
                .await
                .unwrap();
            storage.put("events", b"one").await.unwrap();
            storage.put("events", b"two").await.unwrap();
            drop(storage);
            let topic_path = path.join(DATA_DIRECTORY).join("events");
            assert!(topic_path.join("0.log").exists());
            assert!(topic_path.join("0.index").exists());
            assert!(topic_path.join("0.timestamps").exists());
            let storage = Storage::new(config).await.unwrap();
            assert_eq!(
                storage.get("events", 0).await.unwrap(),
                Some(b"one".to_vec())
            );
            assert_eq!(
                storage.get("events", 1).await.unwrap(),
                Some(b"two".to_vec())
            );
            let _ = std::fs::remove_dir_all(&path);
        });
    }

    #[test]
    fn topic_meta_round_trips() {
        let path = temp_path("meta");
        std::fs::remove_dir_all(&path).ok();
        let config = StorageConfig { path: path.clone() };
        let result = tokio_uring::start(async {
            let storage = Storage::new(config.clone()).await.unwrap();
            storage
                .create_topic("events", 1024, 4096, 3600)
                .await
                .unwrap();
            let meta = storage.get_topic_meta("events").await.unwrap().unwrap();
            assert_eq!(meta.topic_name, "events");
            assert_eq!(meta.segment_max_size, 1024);
            assert_eq!(meta.max_size, 4096);
            assert_eq!(meta.retention_message_time, 3600);
            assert!(path.join(METADATA_DIRECTORY).join("events").exists());
            // Creating an existing topic fails.
            assert!(matches!(
                storage.create_topic("events", 1, 1, 1).await,
                Err(error::CreateTopicError::TopicAlreadyExists)
            ));
            // Getting metadata of a missing topic returns nothing.
            assert_eq!(storage.get_topic_meta("missing").await.unwrap(), None);
            // Putting to a missing topic is a no-op.
            storage.put("missing", b"nope").await.unwrap();
            assert_eq!(storage.get("missing", 0).await.unwrap(), None);
            // Metadata survives a reopen.
            drop(storage);
            let storage = Storage::new(config.clone()).await.unwrap();
            let meta = storage.get_topic_meta("events").await.unwrap().unwrap();
            assert_eq!(meta.segment_max_size, 1024);
            storage.delete_topic("events").await.unwrap();
            assert!(!path.join(DATA_DIRECTORY).join("events").exists());
            assert!(!path.join(METADATA_DIRECTORY).join("events").exists());
            // Deleting a missing topic is a no-op.
            storage.delete_topic("events").await.unwrap();
            let _ = std::fs::remove_dir_all(&path);
        });
        result
    }
}
