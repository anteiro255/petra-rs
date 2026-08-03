use tokio::net::TcpStream;

pub mod request_handler;

pub struct Handler {
    stream: TcpStream,
}

impl Handler {
    pub fn new(stream: TcpStream) -> Handler {
        Handler { stream }
    }

    pub async fn handle(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
