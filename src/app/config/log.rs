const ENV_LOG_PREFIX: &str = const_format::formatcp!("{}LOG_", super::ENV_PREFIX);

use super::load_env::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogLevel {
    Debug,
    Info,
    Warn,
    Error,
    Off,
}

#[derive(Debug, Clone)]
pub struct LogConfig {
    pub level: LogLevel,
}

impl Default for LogConfig {
    fn default() -> Self {
        Self {
            level: LogLevel::Info,
        }
    }
}

impl LogConfig {
    pub fn from_env() -> Self {
        let mut config = Self::default();

        load_string(const_format::formatcp!("{}LEVEL", ENV_LOG_PREFIX)).do_or_log(|value| {
            match value.to_ascii_lowercase().as_str() {
                "debug" => config.level = LogLevel::Debug,
                "info" => config.level = LogLevel::Info,
                "warn" => config.level = LogLevel::Warn,
                "error" => config.level = LogLevel::Error,
                "off" => config.level = LogLevel::Off,
                _ => tracing::error!(value = %value, "invalid log level; using default"),
            }
        });

        config
    }
}
