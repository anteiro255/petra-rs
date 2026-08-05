const ENV_RAFT_PREFIX: &str = const_format::formatcp!("{}RAFT_", super::ENV_PREFIX);

use std::net::SocketAddr;

use super::load_env::*;

#[derive(Debug, Clone)]
pub struct RaftConfig {
    pub enabled: bool,
    pub node_id: Option<u64>,
    pub peer_addresses: Vec<SocketAddr>,
    pub topic_replications: u32,
}

impl Default for RaftConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            node_id: None,
            peer_addresses: Vec::new(),
            topic_replications: 1,
        }
    }
}

impl RaftConfig {
    pub fn from_env() -> Self {
        let mut config = Self::default();

        load_bool(const_format::formatcp!("{}ENABLED", ENV_RAFT_PREFIX))
            .do_or_log(|value| config.enabled = value);
        load_u64(const_format::formatcp!("{}NODE_ID", ENV_RAFT_PREFIX))
            .do_or_log(|value| config.node_id = Some(value));
        load_u32(const_format::formatcp!(
            "{}TOPIC_REPLICATIONS",
            ENV_RAFT_PREFIX
        ))
        .do_or_log(|value| config.topic_replications = value);

        load_string(const_format::formatcp!("{}PEER_ADDRESSES", ENV_RAFT_PREFIX)).do_or_log(
            |value| {
                config.peer_addresses = value
                    .split(',')
                    .filter_map(|address| match address.trim().parse() {
                        Ok(address) => Some(address),
                        Err(_) => {
                            tracing::error!(address = address.trim(), "invalid Raft peer address");
                            None
                        }
                    })
                    .collect();
            },
        );

        config
    }
}
