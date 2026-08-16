use std::sync::Arc;

use tokio::net::TcpListener;

use crate::app::config::ServerConfig;

use super::raft::Raft;

pub mod protocol;
pub mod stream_handler;

pub struct Server {
    pub config: ServerConfig,
    raft: Arc<Raft>,
}

impl Server {
    pub fn new(config: ServerConfig, raft: Arc<Raft>) -> Self {
        Self { config, raft }
    }

    pub async fn run(&self) -> std::io::Result<()> {
        let listener = TcpListener::bind(self.config.address).await?;
        tracing::info!(address = %self.config.address, "The server started listening");

        loop {
            let (stream, addr) = listener.accept().await?;
            let handler = stream_handler::Handler::new(
                stream,
                addr,
                Arc::clone(&self.raft),
                self.config.clone(),
            );
            tokio::spawn(async move {
                if let Err(error) = handler.handle().await {
                    tracing::error!(%error, address = %addr, "connection handler failed");
                }
            });
        }
    }
}
