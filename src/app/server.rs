use std::sync::Arc;

use tokio_uring::net::TcpListener;

use crate::app::config::ServerConfig;

use super::storage::Storage;

pub mod protocol;
pub mod stream_handler;

pub struct Server {
    pub config: ServerConfig,
    storage: Arc<Storage>,
}

impl Server {
    pub fn new(config: ServerConfig, storage: Arc<Storage>) -> Self {
        Self { config, storage }
    }

    pub async fn run(&self) -> std::io::Result<()> {
        let listener = TcpListener::bind(self.config.address)?;
        tracing::info!(address = %self.config.address, "The server started listening");

        loop {
            let (stream, addr) = listener.accept().await?;
            let handler = stream_handler::Handler::new(
                stream,
                addr,
                Arc::clone(&self.storage),
                self.config.clone(),
            );
            tokio_uring::spawn(async move {
                if let Err(error) = handler.handle().await {
                    tracing::error!(%error, address = %addr, "connection handler failed");
                }
            });
        }
    }
}
