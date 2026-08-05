use std::sync::Arc;

use config::AppConfig;

pub mod config;
pub mod log;
pub mod server;
pub mod storage;

pub struct App {
    pub config: AppConfig,
    pub server: server::Server,
    pub storage: Arc<storage::Storage>,
}

impl App {
    pub fn new(config: AppConfig) -> Self {
        let storage = Arc::new(storage::Storage::new(config.storage.clone()));
        let server = server::Server::new(config.server.clone(), Arc::clone(&storage));
        Self {
            config,
            server,
            storage,
        }
    }

    pub async fn run(self) -> std::io::Result<()> {
        self.server.run().await
    }
}
