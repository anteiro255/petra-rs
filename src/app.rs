use std::sync::Arc;

use config::AppConfig;

pub mod config;
pub mod log;
pub mod raft;
pub mod server;
pub mod storage;

pub struct App {
    pub config: AppConfig,
    pub server: server::Server,
    pub storage: Arc<storage::Storage>,
    pub raft: Arc<raft::Raft>,
}

impl App {
    pub async fn new(config: AppConfig) -> Result<Self, storage::error::InitError> {
        let storage = Arc::new(storage::Storage::new(config.storage.clone()).await?);
        let raft = Arc::new(
            raft::Raft::new(config.raft.clone(), Arc::clone(&storage))
                .await
                .map_err(storage::error::InitError::Io)?,
        );
        let server = server::Server::new(config.server.clone(), Arc::clone(&raft));
        Ok(Self {
            config,
            server,
            storage,
            raft,
        })
    }

    pub async fn run(self) -> std::io::Result<()> {
        self.server.run().await
    }
}
