use std::net::SocketAddr;
use std::sync::Arc;

use tokio::{io::AsyncReadExt, net::TcpStream};

use crate::app::{
    config::ServerConfig,
    server::protocol::{Request, Response, ResponseEncoder, ResponseType},
    storage::Storage,
};

const REQUEST_HEADER_SIZE: usize = 5;
const LETTER_HEADER_SIZE: usize = 4;

pub struct Handler {
    stream: TcpStream,
    addr: SocketAddr,
    storage: Arc<Storage>,
    config: ServerConfig,
    request_buffer: Vec<u8>,
}

impl Handler {
    pub fn new(
        stream: TcpStream,
        addr: SocketAddr,
        storage: Arc<Storage>,
        config: ServerConfig,
    ) -> Self {
        Self {
            stream,
            addr,
            storage,
            config,
            request_buffer: Vec::new(),
        }
    }

    pub async fn handle(mut self) -> std::io::Result<()> {
        tracing::info!(address = %self.addr, "The server accepted a connection");

        loop {
            match self.handle_letter().await {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => break,
                Err(error) => return Err(error),
            }
        }

        tracing::info!(address = %self.addr, "The server closed the connection");
        Ok(())
    }

    async fn handle_letter(&mut self) -> std::io::Result<()> {
        let mut letter_header = [0u8; LETTER_HEADER_SIZE];
        match self.config.idle_timeout {
            Some(timeout) => {
                tokio::time::timeout(timeout, self.stream.read_exact(&mut letter_header[..1]))
                    .await
                    .map_err(|_| timed_out("idle timeout waiting for a letter"))??;
            }
            None => {
                self.stream.read_exact(&mut letter_header[..1]).await?;
            }
        }

        tokio::time::timeout(self.config.read_timeout, async {
            self.stream.read_exact(&mut letter_header[1..]).await?;
            let letter_size = u32::from_be_bytes(letter_header) as usize;

            self.request_buffer.clear();
            self.request_buffer
                .try_reserve_exact(letter_size)
                .map_err(|_| invalid_data("request letter is too large"))?;
            self.request_buffer.resize(letter_size, 0);
            self.stream.read_exact(&mut self.request_buffer).await
        })
        .await
        .map_err(|_| timed_out("read timeout while reading a letter"))??;

        let mut encoder = ResponseEncoder::new();
        let mut request_offset = 0;
        while request_offset < self.request_buffer.len() {
            let remaining = &self.request_buffer[request_offset..];
            if remaining.len() < REQUEST_HEADER_SIZE {
                return Err(invalid_data("request letter contains a truncated request"));
            }

            let body_size = u32::from_be_bytes(remaining[..4].try_into().unwrap()) as usize;
            let request_size = REQUEST_HEADER_SIZE
                .checked_add(body_size)
                .ok_or_else(|| invalid_data("request is too large"))?;
            let request_end = request_offset
                .checked_add(request_size)
                .ok_or_else(|| invalid_data("request offset overflow"))?;
            if request_end > self.request_buffer.len() {
                return Err(invalid_data("request letter contains a truncated request"));
            }

            let request = Request::try_from(&self.request_buffer[request_offset..request_end])
                .map_err(|error| invalid_data(error.to_string()))?;
            let response_type = request_type(&request);
            let response: Response = self.storage.exec_req(&request).await;
            encoder
                .push(response, response_type)
                .map_err(|error| invalid_data(error.to_string()))?;

            request_offset = request_end;
        }

        encoder
            .write_letter(&mut self.stream)
            .await
            .map_err(|error| invalid_data(error.to_string()))
    }
}

fn request_type(request: &Request<'_>) -> ResponseType {
    match request {
        Request::Get { .. } => ResponseType::Get,
        Request::Put { .. } => ResponseType::Put,
        Request::CreateTopic { .. } => ResponseType::CreateTopic,
        Request::GetTopicMeta { .. } => ResponseType::GetTopicMeta,
        Request::DeleteTopic { .. } => ResponseType::DeleteTopic,
        Request::GetTopics => ResponseType::GetTopics,
    }
}

fn invalid_data(message: impl Into<String>) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, message.into())
}

fn timed_out(message: &'static str) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::TimedOut, message)
}
