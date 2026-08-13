use std::{net::SocketAddr, sync::Arc};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

use crate::app::{
    config::ServerConfig,
    server::protocol::{Request, Response, ResponseType},
    storage::{Storage, TopicMetadata},
};

const REQUEST_HEADER_SIZE: usize = 5;
const LETTER_HEADER_SIZE: usize = 4;

pub struct Handler {
    stream: TcpStream,
    addr: SocketAddr,
    storage: Arc<Storage>,
    config: ServerConfig,
    request_buffer: Vec<u8>,
    response_buffer: Vec<u8>,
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
            response_buffer: Vec::new(),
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

        self.response_buffer.clear();
        self.response_buffer.resize(LETTER_HEADER_SIZE, 0);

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

            match self.storage.exec_req(&request).await {
                Response::Get(Ok(message)) => {
                    append_get_response(&mut self.response_buffer, message.as_ref())?;
                }
                Response::Get(Err(error)) => return Err(storage_error(error)),
                Response::Put(Ok(())) => {
                    append_put_response(&mut self.response_buffer, true);
                }
                Response::Put(Err(error)) => return Err(storage_error(error)),
                Response::CreateTopic(Ok(())) => {
                    append_bool_response(
                        &mut self.response_buffer,
                        ResponseType::CreateTopic,
                        true,
                    );
                }
                Response::CreateTopic(Err(error)) => return Err(storage_error(error)),
                Response::GetTopicMeta(Ok(meta)) => {
                    append_get_topic_meta_response(&mut self.response_buffer, &meta)?;
                }
                Response::GetTopicMeta(Err(error)) => return Err(storage_error(error)),
                Response::DeleteTopic(Ok(())) => {
                    append_bool_response(
                        &mut self.response_buffer,
                        ResponseType::DeleteTopic,
                        true,
                    );
                }
                Response::DeleteTopic(Err(error)) => return Err(storage_error(error)),
            }

            request_offset = request_end;
        }

        let response_size = self
            .response_buffer
            .len()
            .checked_sub(LETTER_HEADER_SIZE)
            .and_then(|size| u32::try_from(size).ok())
            .ok_or_else(|| invalid_data("response letter is too large"))?;
        self.response_buffer[..LETTER_HEADER_SIZE].copy_from_slice(&response_size.to_be_bytes());
        self.stream.write_all(&self.response_buffer).await
    }
}

fn append_get_response(buffer: &mut Vec<u8>, message: &[u8]) -> std::io::Result<()> {
    let message_size =
        u32::try_from(message.len()).map_err(|_| invalid_data("response message is too large"))?;
    let body_size = 4u32
        .checked_add(message_size)
        .ok_or_else(|| invalid_data("response body is too large"))?;
    buffer.extend_from_slice(&body_size.to_be_bytes());
    buffer.push(ResponseType::Get.into());
    buffer.extend_from_slice(&message_size.to_be_bytes());
    buffer.extend_from_slice(message);
    Ok(())
}

fn append_put_response(buffer: &mut Vec<u8>, ok: bool) {
    append_bool_response(buffer, ResponseType::Put, ok);
}

fn append_bool_response(buffer: &mut Vec<u8>, response_type: ResponseType, ok: bool) {
    buffer.extend_from_slice(&1u32.to_be_bytes());
    buffer.push(response_type.into());
    buffer.push(u8::from(ok));
}

fn append_get_topic_meta_response(
    buffer: &mut Vec<u8>,
    meta: &TopicMetadata,
) -> std::io::Result<()> {
    let topic_name_size = u32::try_from(meta.topic_name.len())
        .map_err(|_| invalid_data("response topic name is too large"))?;
    let body_size = 4u32
        .checked_add(topic_name_size)
        .and_then(|size| size.checked_add(12))
        .ok_or_else(|| invalid_data("response body is too large"))?;
    buffer.extend_from_slice(&body_size.to_be_bytes());
    buffer.push(ResponseType::GetTopicMeta.into());
    buffer.extend_from_slice(&topic_name_size.to_be_bytes());
    buffer.extend_from_slice(meta.topic_name.as_bytes());
    buffer.extend_from_slice(&meta.segment_max_size.to_be_bytes());
    buffer.extend_from_slice(&meta.max_size.to_be_bytes());
    buffer.extend_from_slice(&meta.retention_message_time.to_be_bytes());
    Ok(())
}

fn storage_error(error: impl std::error::Error + Send + Sync + 'static) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::Other, error)
}

fn invalid_data(message: impl Into<String>) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, message.into())
}

fn timed_out(message: &'static str) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::TimedOut, message)
}
