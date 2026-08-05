const ENV_SERVER_PREFIX: &str = const_format::formatcp!("{}SERVER_", super::ENV_PREFIX);

use std::{net::SocketAddr, time::Duration};

use super::load_env::*;

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub address: SocketAddr,
    pub idle_timeout: Option<Duration>,
    pub read_timeout: Duration,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            address: "0.0.0.0:9092".parse().unwrap(),
            idle_timeout: None,
            read_timeout: Duration::from_secs(5),
        }
    }
}

impl ServerConfig {
    pub fn from_env() -> Self {
        let mut config = Self::default();

        load_socket_addr(const_format::formatcp!("{}ADDRESS", ENV_SERVER_PREFIX))
            .do_or_log(|value| config.address = value);
        load_optional_duration(const_format::formatcp!("{}IDLE_TIMEOUT", ENV_SERVER_PREFIX))
            .do_or_log(|value| config.idle_timeout = value);
        load_duration(const_format::formatcp!("{}READ_TIMEOUT", ENV_SERVER_PREFIX))
            .do_or_log(|value| config.read_timeout = value);

        config
    }
}
