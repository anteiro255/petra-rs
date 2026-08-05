const ENV_STORAGE_PREFIX: &str = const_format::formatcp!("{}STORAGE_", super::ENV_PREFIX);

use std::path::PathBuf;

use super::load_env::*;

#[derive(Debug, Clone)]
pub struct StorageConfig {
    pub path: PathBuf,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            path: PathBuf::from("/var/lib/petra/"),
        }
    }
}

impl StorageConfig {
    pub fn from_env() -> Self {
        let mut config = Self::default();

        load_path(const_format::formatcp!("{}PATH", ENV_STORAGE_PREFIX))
            .do_or_log(|value| config.path = value);

        config
    }
}
