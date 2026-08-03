use petra_rs::server;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();

    let server = server::Server::new(":8080".parse().unwrap());
    if let Err(error) = server.run().await {
        tracing::error!(%error, "server error");
    }
}
