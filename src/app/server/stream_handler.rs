use std::{net::SocketAddr, sync::Arc};

use tokio_uring::net::TcpStream;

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
                Err(error) => {
                    // Shut the socket down so the peer sees the close promptly.
                    // Without this, the in-flight read op (parked in the uring
                    // driver after a timeout) keeps a reference to the fd alive
                    // until the kernel completes it, which never happens while
                    // the peer stays silent.
                    let _ = self.stream.shutdown(std::net::Shutdown::Both);
                    return Err(error);
                }
            }
        }

        tracing::info!(address = %self.addr, "The server closed the connection");
        Ok(())
    }

    async fn handle_letter(&mut self) -> std::io::Result<()> {
        let mut letter_header = [0u8; LETTER_HEADER_SIZE];
        let mut header_len;
        // tokio-uring reads are ownership-based: `read` consumes a buffer and
        // returns it with `len` set to however many bytes arrived. Partial
        // reads can happen without EOF, so letters are accumulated by loop.
        // The idle timeout bounds the wait for the first byte of a letter;
        // the read timeout bounds the rest of the letter. Both wrap the read
        // in a tokio timer (the tokio-uring runtime is a tokio runtime).
        match self.config.idle_timeout {
            Some(timeout) => {
                let (result, byte) = tokio::time::timeout(timeout, self.stream.read(vec![0u8; 1]))
                    .await
                    .map_err(|_| timed_out("idle timeout waiting for a letter"))?;
                result?;
                byte_is_empty(&byte)?;
                letter_header[0] = byte[0];
            }
            None => {
                let (result, byte) = self.stream.read(vec![0u8; 1]).await;
                result?;
                byte_is_empty(&byte)?;
                letter_header[0] = byte[0];
            }
        }
        header_len = 1;

        tokio::time::timeout(self.config.read_timeout, async {
            // Finish the header, reading as much as arrives in one shot.
            while header_len < LETTER_HEADER_SIZE {
                let (result, bytes) = self
                    .stream
                    .read(vec![0u8; LETTER_HEADER_SIZE - header_len])
                    .await;
                let count = result?;
                if count == 0 {
                    return Err(closed_eof(
                        "the connection closed while reading a letter header",
                    ));
                }
                letter_header[header_len..header_len + count].copy_from_slice(&bytes[..count]);
                header_len += count;
            }

            let letter_size = u32::from_be_bytes(letter_header) as usize;
            self.request_buffer.clear();
            self.request_buffer
                .try_reserve_exact(letter_size)
                .map_err(|_| invalid_data("request letter is too large"))?;
            // Read the body, looping on partial reads (which a slow client or
            // full socket buffers can produce).
            let mut received = 0;
            while received < letter_size {
                let (result, bytes) = self.stream.read(vec![0u8; letter_size - received]).await;
                let count = result?;
                if count == 0 {
                    return Err(closed_eof("before the letter arrived in full"));
                }
                self.request_buffer.extend_from_slice(&bytes[..count]);
                received += count;
            }
            Ok::<(), std::io::Error>(())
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
        // Writes are ownership-based too: hand the buffer to `write_all` and
        // take it back so it can be reused as scratch for the next letter.
        let (result, buf) = self
            .stream
            .write_all(std::mem::take(&mut self.response_buffer))
            .await;
        result?;
        self.response_buffer = buf;
        Ok(())
    }
}

fn byte_is_empty(byte: &[u8]) -> std::io::Result<()> {
    if byte.is_empty() {
        Err(closed_eof("before a letter arrived"))
    } else {
        Ok(())
    }
}

fn closed_eof(phase: &str) -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::UnexpectedEof,
        format!("the connection closed {phase}"),
    )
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
