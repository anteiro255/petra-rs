use std::{net::SocketAddr, sync::Arc};

pub mod server;
pub mod storage;

pub struct App {
    pub server: server::Server,
    pub storage: Arc<storage::Storage>,
}

impl App {
    pub fn new(addr: SocketAddr) -> Self {
        let storage = Arc::new(storage::Storage::new());
        let server = server::Server::new(addr, Arc::clone(&storage));
        Self { server, storage }
    }

    pub async fn run(self) -> std::io::Result<()> {
        self.server.run().await
    }
}
