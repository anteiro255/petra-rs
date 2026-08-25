use crate::app::server::protocol::{Response, ResponseError, ResponseOK};
use crate::app::{config::StorageConfig, server::protocol};
use std::{collections::HashMap, sync::Arc};
use tokio::{
    fs,
    sync::{Mutex, RwLock},
};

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
        fs::create_dir_all(&data)
            .await
            .map_err(error::InitError::Io)?;
        let metadata_directory = config.path.join(METADATA_DIRECTORY);
        fs::create_dir_all(&metadata_directory)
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
    pub async fn exec_req(&self, request: &protocol::Request<'_>) -> protocol::Response {
        match request {
            protocol::Request::Get { topic_name, offset } => self.get(topic_name, *offset).await,
            protocol::Request::Put {
                topic_name,
                message,
            } => self.put(topic_name, message).await,
            protocol::Request::CreateTopic {
                topic_name,
                segment_max_size,
                max_size,
                retention_message_time,
            } => {
                self.create_topic(
                    topic_name,
                    *segment_max_size,
                    *max_size,
                    *retention_message_time,
                )
                .await
            }
            protocol::Request::GetTopicMeta { topic_name } => self.get_topic_meta(topic_name).await,
            protocol::Request::DeleteTopic { topic_name } => self.delete_topic(topic_name).await,
            protocol::Request::GetTopics => self.get_topics().await,
        }
    }

    /// Appends a message to a topic. If the topic does not exist, this is a
    /// no-op: topics are only created through `create_topic`.
    pub async fn put(&self, topic_name: &str, payload: &[u8]) -> Response {
        if !is_valid_topic_name(topic_name) {
            return Err(ResponseError::InvalidTopicName);
        }
        let topic = match self.topics.read().await.get(topic_name).cloned() {
            Some(topic) => topic,
            None => return Ok(ResponseOK::Put),
        };
        match topic.lock().await.append(payload).await {
            Ok(response) => Ok(response),
            Err(error) => {
                tracing::error!(%error, topic = topic_name, "failed to append message");
                Err(ResponseError::Internal)
            }
        }
    }

    /// Reads the message at the given topic offset.
    pub async fn get(&self, topic_name: &str, offset: u32) -> Response {
        let topic = match self.topics.read().await.get(topic_name).cloned() {
            Some(topic) => topic,
            None => return Err(ResponseError::TopicNotFound),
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
            None => return Err(ResponseError::NoValueAtOffset),
        };
        // Position of the message within the segment: its topic offset minus the
        // segment's base offset gives the index into the index file.
        let index_in_entry = offset - segment.base_offset;
        if index_in_entry as usize >= segment.entry_count {
            return Err(ResponseError::NoValueAtOffset);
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
        use tokio::io::{AsyncReadExt, AsyncSeekExt};
        let result = async {
            segment
                .log_file
                .seek(std::io::SeekFrom::Start(position))
                .await?;
            let mut message = vec![0; (end - position) as usize];
            segment.log_file.read_exact(&mut message).await?;
            Ok::<_, std::io::Error>(message)
        }
        .await;
        result
            .map(ResponseOK::Get)
            .map_err(|error| log_internal_error(error, "failed to read message"))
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
    ) -> Response {
        if !is_valid_topic_name(topic_name) {
            return Err(ResponseError::InvalidTopicName);
        }
        let mut topics = self.topics.write().await;
        if topics.contains_key(topic_name) {
            return Err(ResponseError::TopicAlreadyExists);
        }
        let data_directory = self.config.path.join(DATA_DIRECTORY).join(topic_name);
        fs::create_dir_all(&data_directory)
            .await
            .map_err(|error| log_internal_error(error, "failed to create topic directory"))?;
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
        if let Err(error) = self.write_topic_meta(&metadata).await {
            tracing::error!(%error, topic = topic_name, "failed to persist topic metadata");
            return Err(ResponseError::Internal);
        }
        Ok(ResponseOK::CreateTopic)
    }

    /// Returns the metadata of the topic with the given name, or an error if the
    /// topic does not exist.
    pub async fn get_topic_meta(&self, topic_name: &str) -> Response {
        let path = self.config.path.join(METADATA_DIRECTORY).join(topic_name);
        let bytes = match fs::read(&path).await {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Err(ResponseError::TopicNotFound);
            }
            Err(error) => {
                return Err(log_internal_error(error, "reading topic metadata"));
            }
        };
        match topic::TopicMetadata::from_bytes(&bytes) {
            Ok(meta) => Ok(ResponseOK::GetTopicMeta(meta)),
            Err(error) => {
                tracing::error!(%error, topic = topic_name, "topic metadata is corrupt");
                Err(ResponseError::Internal)
            }
        }
    }

    /// Deletes the topic with the given name, removing its data directory and
    /// its metadata file. If the topic does not exist, this is a no-op.
    pub async fn delete_topic(&self, topic_name: &str) -> Response {
        let mut topics = self.topics.write().await;
        let topic = match topics.remove(topic_name) {
            Some(topic) => topic,
            None => return Ok(ResponseOK::DeleteTopic),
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
        fs::remove_dir_all(&topic.directory)
            .await
            .map_err(|error| log_internal_error(error, "removing topic directory"))?;
        fs::remove_file(self.config.path.join(METADATA_DIRECTORY).join(topic_name))
            .await
            .map_err(|error| log_internal_error(error, "removing topic metadata file"))?;
        Ok(ResponseOK::DeleteTopic)
    }


    /// Returns the names of every topic currently loaded in memory (sorted).
    pub async fn get_topics(&self) -> Response {
        let topics = self.topics.read().await;
        let mut names: Vec<String> = topics.keys().cloned().collect();
        names.sort();
        Ok(ResponseOK::GetTopics(names))
    }

    /// Persists the given topic metadata to its file under `metadata/`.
    async fn write_topic_meta(&self, meta: &topic::TopicMetadata) -> std::io::Result<()> {
        let path = self
            .config
            .path
            .join(METADATA_DIRECTORY)
            .join(&meta.topic_name);
        let bytes = meta.to_bytes()?;
        fs::write(path, bytes).await
    }
}

/// Logs an unexpected internal error and collapses it to the opaque
/// `Internal` error so no internal detail leaks to the client.
fn log_internal_error(
    error: impl std::fmt::Display + std::fmt::Debug,
    context: &str,
) -> ResponseError {
    tracing::error!(%error, "storage: {context}");
    ResponseError::Internal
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
    #[tokio::test]
    async fn persists_segmented_topic_across_reopen() {
        let path = std::env::temp_dir().join(format!("petra-segments-{}", std::process::id()));
        let _ = fs::remove_dir_all(&path).await;
        let config = StorageConfig { path: path.clone() };
        let storage = Storage::new(config.clone()).await.unwrap();
        storage
            .create_topic("events", 1024, 4096, 3600)
            .await
            .unwrap();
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
            ResponseOK::Get(b"one".to_vec())
        );
        assert_eq!(
            storage.get("events", 1).await.unwrap(),
            ResponseOK::Get(b"two".to_vec())
        );
        // Requesting an offset beyond the last message is an error.
        assert!(matches!(
            storage.get("events", 2).await,
            Err(ResponseError::NoValueAtOffset)
        ));
        let _ = fs::remove_dir_all(path).await;
    }

    #[tokio::test]
    async fn topic_meta_round_trips() {
        let path = std::env::temp_dir().join(format!("petra-meta-{}", std::process::id()));
        let _ = fs::remove_dir_all(&path).await;
        let config = StorageConfig { path: path.clone() };
        let storage = Storage::new(config.clone()).await.unwrap();

        storage
            .create_topic("events", 1024, 4096, 3600)
            .await
            .unwrap();
        let meta = storage.get_topic_meta("events").await.unwrap();
        let ResponseOK::GetTopicMeta(meta) = meta else {
            panic!("expected get topic meta response");
        };
        assert_eq!(meta.topic_name, "events");
        assert_eq!(meta.segment_max_size, 1024);
        assert_eq!(meta.max_size, 4096);
        assert_eq!(meta.retention_message_time, 3600);
        assert!(
            fs::try_exists(path.join(METADATA_DIRECTORY).join("events"))
                .await
                .unwrap()
        );

        // Creating an existing topic fails.
        assert!(matches!(
            storage.create_topic("events", 1, 1, 1).await,
            Err(ResponseError::TopicAlreadyExists)
        ));
        // Getting metadata of a missing topic fails.
        assert!(matches!(
            storage.get_topic_meta("missing").await,
            Err(ResponseError::TopicNotFound)
        ));
        // Putting to a missing topic is a no-op.
        storage.put("missing", b"nope").await.unwrap();
        // Getting from a missing topic fails.
        assert!(matches!(
            storage.get("missing", 0).await,
            Err(ResponseError::TopicNotFound)
        ));

        // Metadata survives a reopen.
        drop(storage);
        let storage = Storage::new(config.clone()).await.unwrap();
        let meta = storage.get_topic_meta("events").await.unwrap();
        let ResponseOK::GetTopicMeta(meta) = meta else {
            panic!("expected get topic meta response");
        };
        assert_eq!(meta.segment_max_size, 1024);

        storage.delete_topic("events").await.unwrap();
        assert!(
            !fs::try_exists(path.join(DATA_DIRECTORY).join("events"))
                .await
                .unwrap()
        );
        assert!(
            !fs::try_exists(path.join(METADATA_DIRECTORY).join("events"))
                .await
                .unwrap()
        );
        // Deleting a missing topic is a no-op.
        storage.delete_topic("events").await.unwrap();

        let _ = fs::remove_dir_all(path).await;
    }
}
