use std::sync::Arc;

use tokio::net::TcpListener;

use super::storage::Storage;

pub mod protocol;
pub mod stream_handler;

pub struct Server {
    addr: std::net::SocketAddr,
    storage: Arc<Storage>,
}

impl Server {
    pub fn new(addr: std::net::SocketAddr, storage: Arc<Storage>) -> Self {
        Self { addr, storage }
    }

    pub async fn run(&self) -> std::io::Result<()> {
        let listener = TcpListener::bind(self.addr).await?;
        tracing::info!(address = %self.addr, "The server started listening");

        loop {
            let (stream, addr) = listener.accept().await?;
            let handler = stream_handler::Handler::new(stream, addr, Arc::clone(&self.storage));
            tokio::spawn(async move {
                if let Err(error) = handler.handle().await {
                    tracing::error!(%error, address = %addr, "connection handler failed");
                }
            });
        }
    }
}
