use std::{error::Error, fmt};

const ENV_PREFIX: &str = "PETRA_";

mod load_env;
pub mod log;
pub mod raft;
pub mod server;
pub mod storage;

pub use log::{LogConfig, LogLevel};
pub use raft::RaftConfig;
pub use server::ServerConfig;
pub use storage::StorageConfig;

#[derive(Debug, Clone)]
pub struct AppConfig {
    pub server: ServerConfig,
    pub storage: StorageConfig,
    pub raft: RaftConfig,
}

#[derive(Debug)]
pub enum ConfigError {
    InvalidValue { variable: String, value: String },
    MissingValue(&'static str),
}

impl fmt::Display for ConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidValue { variable, value } => {
                write!(formatter, "invalid value for {variable}: {value:?}")
            }
            Self::MissingValue(variable) => {
                write!(formatter, "missing required variable: {variable}")
            }
        }
    }
}

impl Error for ConfigError {}

impl AppConfig {
    pub fn from_env() -> Result<Self, ConfigError> {
        let raft = RaftConfig::from_env();
        if raft.enabled && raft.node_id.is_none() {
            return Err(ConfigError::MissingValue("PETRA_RAFT_NODE_ID"));
        }
        if raft.topic_replications == 0 {
            return Err(ConfigError::InvalidValue {
                variable: "PETRA_RAFT_TOPIC_REPLICATIONS".to_owned(),
                value: "must be greater than zero".to_owned(),
            });
        }

        Ok(Self {
            server: ServerConfig::from_env(),
            storage: StorageConfig::from_env(),
            raft,
        })
    }
}
