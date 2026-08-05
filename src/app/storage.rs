mod message;

use std::{collections::HashMap, sync::RwLock};

pub use message::Message;

use crate::app::{config::StorageConfig, server::protocol};

#[derive(Debug)]
pub struct Storage {
    config: StorageConfig,
    topics: RwLock<HashMap<String, Vec<Message>>>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    TopicNameTooLong,
    MessageTooLarge,
    LockPoisoned,
}

impl std::fmt::Display for Error {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TopicNameTooLong => write!(formatter, "topic name is too long"),
            Self::MessageTooLarge => write!(formatter, "message is too large"),
            Self::LockPoisoned => write!(formatter, "storage lock is poisoned"),
        }
    }
}

impl std::error::Error for Error {}

impl Storage {
    pub fn new(config: StorageConfig) -> Self {
        Self {
            config,
            topics: RwLock::new(HashMap::new()),
        }
    }

    pub fn exec_req(
        &self,
        request: &protocol::Request<'_>,
    ) -> Result<protocol::Response<'static>, Error> {
        match request {
            protocol::Request::Get { topic_name, offset } => {
                let message = self
                    .get(topic_name, *offset)?
                    .map(|message| message.payload)
                    .unwrap_or_default();
                Ok(protocol::Response::Get {
                    message: message.into(),
                })
            }
            protocol::Request::Put {
                topic_name,
                message,
            } => {
                self.put(topic_name, message)?;
                Ok(protocol::Response::Put { ok: true })
            }
        }
    }

    pub fn config(&self) -> &StorageConfig {
        &self.config
    }

    pub fn put(&self, topic_name: &str, payload: &[u8]) -> Result<u32, Error> {
        u32::try_from(topic_name.len()).map_err(|_| Error::TopicNameTooLong)?;
        if payload.len() > u32::MAX as usize {
            return Err(Error::MessageTooLarge);
        }

        let mut topics = self.topics.write().map_err(|_| Error::LockPoisoned)?;
        let messages = topics.entry(topic_name.to_owned()).or_default();
        let offset = u32::try_from(messages.len()).map_err(|_| Error::MessageTooLarge)?;
        messages.push(Message {
            offset,
            payload: payload.to_owned(),
        });
        Ok(offset)
    }

    pub fn get(&self, topic_name: &str, offset: u32) -> Result<Option<Message>, Error> {
        let topics = self.topics.read().map_err(|_| Error::LockPoisoned)?;
        Ok(topics
            .get(topic_name)
            .and_then(|messages| messages.get(offset as usize))
            .cloned())
    }

    pub fn delete_topic(&self, topic_name: &str) -> Result<bool, Error> {
        let mut topics = self.topics.write().map_err(|_| Error::LockPoisoned)?;
        Ok(topics.remove(topic_name).is_some())
    }

    pub fn topic_count(&self) -> Result<usize, Error> {
        let topics = self.topics.read().map_err(|_| Error::LockPoisoned)?;
        Ok(topics.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::server::protocol::Response;

    fn test_config() -> StorageConfig {
        StorageConfig {
            path: std::path::PathBuf::from("/tmp/petra-test"),
        }
    }

    #[test]
    fn puts_messages_with_monotonic_offsets() {
        let storage = Storage::new(test_config());

        assert_eq!(storage.put("events", b"one"), Ok(0));
        assert_eq!(storage.put("events", b"two"), Ok(1));
        assert_eq!(storage.get("events", 0).unwrap().unwrap().payload, b"one");
        assert_eq!(storage.get("events", 1).unwrap().unwrap().payload, b"two");
    }

    #[test]
    fn offsets_are_independent_per_topic() {
        let storage = Storage::new(test_config());

        assert_eq!(storage.put("one", b"message"), Ok(0));
        assert_eq!(storage.put("two", b"message"), Ok(0));
        assert_eq!(storage.get("missing", 0).unwrap(), None);
    }

    #[test]
    fn exec_req_returns_owned_results() {
        let storage = Storage::new(test_config());
        let put = protocol::Request::Put {
            topic_name: "events",
            message: b"hello",
        };
        assert_eq!(storage.exec_req(&put), Ok(Response::Put { ok: true }));

        let get = protocol::Request::Get {
            topic_name: "events",
            offset: 0,
        };
        assert_eq!(
            storage.exec_req(&get),
            Ok(Response::Get {
                message: b"hello".to_vec().into()
            })
        );
    }

    #[test]
    fn deleting_a_topic_removes_its_messages() {
        let storage = Storage::new(test_config());
        storage.put("events", b"message").unwrap();

        assert!(storage.delete_topic("events").unwrap());
        assert_eq!(storage.get("events", 0).unwrap(), None);
        assert!(!storage.delete_topic("events").unwrap());
    }
}
