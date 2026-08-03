use tokio::net::TcpStream;

pub mod stream_handler;

pub mod protocol;
pub struct Server {
    ip: std::net::SocketAddr,
}
impl Server {
    pub fn new(ip: std::net::SocketAddr) -> Server {
        Server { ip }
    }

    pub async fn run(&self) -> std::io::Result<()> {
        let listener = tokio::net::TcpListener::bind(self.ip).await?;
        tracing::info!(address = %self.ip, "The server started listening");

        loop {
            let (_stream, address) = listener.accept().await?;
            tracing::info!(%address, "The server accepted a connection");
        }
    }

    async fn handle(stream: TcpStream) -> std::io::Result<()> {
        stream_handler::Handler::new(stream).handle().await
    }
}
