use crate::app::{config::StorageConfig, server::protocol};
use std::{collections::HashMap, sync::RwLock};

pub mod error;

#[derive(Debug)]
pub struct Storage {
    config: StorageConfig,
    topics: RwLock<HashMap<String, Vec<Vec<u8>>>>,
}

impl Storage {
    pub fn new(config: StorageConfig) -> Self {
        Self {
            config,
            topics: RwLock::new(HashMap::new()),
        }
    }

    pub fn config(&self) -> &StorageConfig {
        &self.config
    }

    pub fn exec_req(&self, request: &protocol::Request<'_>) -> protocol::Response<'static> {
        match request {
            protocol::Request::Get { topic_name, offset } => {
                protocol::Response::Get(self.get(topic_name, *offset).map(|message| {
                    message
                        .map(std::borrow::Cow::Owned)
                        .unwrap_or_else(|| std::borrow::Cow::Owned(Vec::new()))
                }))
            }
            protocol::Request::Put {
                topic_name,
                message,
            } => protocol::Response::Put(self.put(topic_name, message)),
        }
    }

    pub fn put(&self, topic_name: &str, payload: &[u8]) -> Result<(), error::PutError> {
        if topic_name.len() > u32::MAX as usize {
            return Err(error::PutError::TopicNameTooLong);
        }
        if payload.len() > u32::MAX as usize {
            return Err(error::PutError::MessageTooLarge);
        }

        let mut topics = self
            .topics
            .write()
            .map_err(|_| error::PutError::LockPoisoned)?;
        let messages = topics.entry(topic_name.to_owned()).or_default();
        if messages.len() > u32::MAX as usize {
            return Err(error::PutError::OffsetExhausted);
        }
        messages.push(payload.to_owned());
        Ok(())
    }

    /// `Ok(None)` means that the topic has no message at the requested offset.
    pub fn get(&self, topic_name: &str, offset: u32) -> Result<Option<Vec<u8>>, error::GetError> {
        let topics = self
            .topics
            .read()
            .map_err(|_| error::GetError::LockPoisoned)?;
        Ok(topics
            .get(topic_name)
            .and_then(|messages| messages.get(offset as usize))
            .cloned())
    }
}
