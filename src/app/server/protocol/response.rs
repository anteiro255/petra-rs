use crate::app::storage::TopicMetadata;
use num_enum::{IntoPrimitive, TryFromPrimitive};
use std::{error::Error, fmt};
use tokio::io::{AsyncWrite, AsyncWriteExt};

pub mod error;

use error::ResponseWriteError;

/// The type of response, encoded as a single byte.
#[derive(Debug, Clone, Copy, PartialEq, Eq, IntoPrimitive, TryFromPrimitive)]
#[repr(u8)]
pub enum ResponseType {
    Get,
    Put,
    CreateTopic,
    GetTopicMeta,
    DeleteTopic,
    Ping,
    GetTopics,
}

/// The errors a server sends to a client that can occur regardless of the
/// request type.
///
/// Each value maps to a single `error` byte in the response header: `0` is OK,
/// and the other values cover every error a client can observe. The values are
/// part of the on-wire protocol, so they must not be reordered or renumbered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, IntoPrimitive, TryFromPrimitive)]
#[repr(u8)]
pub enum ResponseError {
    Ok = 0,
    WrongInput = 1,
    Internal = 2,
    InvalidTopicName = 3,
    TopicNotFound = 4,
    TopicAlreadyExists = 5,
    DeadlineExceeded = 6,
    NoValueAtOffset = 7,
}

impl fmt::Display for ResponseError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let description = match self {
            Self::Ok => "ok",
            Self::WrongInput => "malformed or unsupported request",
            Self::Internal => "internal server error",
            Self::InvalidTopicName => "invalid topic name",
            Self::TopicNotFound => "topic not found",
            Self::TopicAlreadyExists => "topic already exists",
            Self::DeadlineExceeded => "request deadline exceeded",
            Self::NoValueAtOffset => "no message at the requested offset",
        };
        write!(formatter, "{description}")
    }
}

impl Error for ResponseError {}

/// The payload a successful response carries. The request-agnostic error code
/// is separate, so a response is either one of these payloads or a
/// [`ResponseError`].
#[derive(Debug, PartialEq, Eq)]
pub enum ResponseOK {
    Get(Vec<u8>),
    Put,
    CreateTopic,
    GetTopicMeta(TopicMetadata),
    DeleteTopic,
    /// Ordered list of topic names known to the broker.
    GetTopics(Vec<String>),
}

/// The result of executing a request: the successful response payload on
/// success, or the request-agnostic [`ResponseError`] on failure.
pub type Response = Result<ResponseOK, ResponseError>;

/// Accumulates raw response bytes and writes them to a stream as a single
/// letter.
///
/// A response is encoded as `[u32 body_size][u8 response_type][u8 error][body]`,
/// where `body_size` is the length of the `[u8] body` field that follows the
/// `error` byte. A response with no payload therefore has `body_size == 0`.
#[derive(Debug, Default)]
pub struct ResponseEncoder {
    buffer: Vec<u8>,
}

impl ResponseEncoder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn into_inner(self) -> Vec<u8> {
        self.buffer
    }

    /// Encodes `response` and appends it to the letter buffer.
    ///
    /// `response_type` is used only when `response` is an error, since a
    /// successful response already carries its type through its variant.
    pub fn push(
        &mut self,
        response: Response,
        response_type: ResponseType,
    ) -> Result<(), ResponseWriteError> {
        match response {
            Ok(ResponseOK::Get(message)) => {
                let message_size = u32::try_from(message.len())
                    .map_err(|_| ResponseWriteError::FieldTooLarge("message"))?;
                let body_size = 4u32
                    .checked_add(message_size)
                    .ok_or(ResponseWriteError::FieldTooLarge("response body"))?;
                self.write_header(ResponseType::Get, ResponseError::Ok.into(), body_size);
                self.buffer.extend_from_slice(&message_size.to_be_bytes());
                self.buffer.extend_from_slice(&message);
            }
            Ok(ResponseOK::Put) => self.write_empty(ResponseType::Put),
            Ok(ResponseOK::CreateTopic) => self.write_empty(ResponseType::CreateTopic),
            Ok(ResponseOK::GetTopicMeta(meta)) => {
                let topic_name_size = u32::try_from(meta.topic_name.len())
                    .map_err(|_| ResponseWriteError::FieldTooLarge("topic name"))?;
                let body_size = 4u32
                    .checked_add(topic_name_size)
                    .and_then(|size| size.checked_add(12))
                    .ok_or(ResponseWriteError::FieldTooLarge("response body"))?;
                self.write_header(
                    ResponseType::GetTopicMeta,
                    ResponseError::Ok.into(),
                    body_size,
                );
                self.buffer
                    .extend_from_slice(&topic_name_size.to_be_bytes());
                self.buffer.extend_from_slice(meta.topic_name.as_bytes());
                self.buffer
                    .extend_from_slice(&meta.segment_max_size.to_be_bytes());
                self.buffer.extend_from_slice(&meta.max_size.to_be_bytes());
                self.buffer
                    .extend_from_slice(&meta.retention_message_time.to_be_bytes());
            }
            Ok(ResponseOK::DeleteTopic) => self.write_empty(ResponseType::DeleteTopic),
            Ok(ResponseOK::GetTopics(names)) => {
                // body: [u32 count] repeated [u32 name_len][name bytes]
                let mut body_size: u32 = 4;
                for name in &names {
                    let name_len = u32::try_from(name.len())
                        .map_err(|_| ResponseWriteError::FieldTooLarge("topic name"))?;
                    body_size = body_size
                        .checked_add(4)
                        .and_then(|s| s.checked_add(name_len))
                        .ok_or(ResponseWriteError::FieldTooLarge("response body"))?;
                }
                self.write_header(ResponseType::GetTopics, ResponseError::Ok.into(), body_size);
                let count = u32::try_from(names.len())
                    .map_err(|_| ResponseWriteError::FieldTooLarge("topic count"))?;
                self.buffer.extend_from_slice(&count.to_be_bytes());
                for name in &names {
                    let name_len = u32::try_from(name.len())
                        .map_err(|_| ResponseWriteError::FieldTooLarge("topic name"))?;
                    self.buffer.extend_from_slice(&name_len.to_be_bytes());
                    self.buffer.extend_from_slice(name.as_bytes());
                }
            }
            Err(error) => self.write_error(response_type, error),
        }
        Ok(())
    }

    /// Writes the accumulated letter (a 4-byte size prefix followed by the
    /// encoded responses) to `writer`.
    pub async fn write_letter<W>(&self, writer: &mut W) -> Result<(), ResponseWriteError>
    where
        W: AsyncWrite + Unpin,
    {
        let letter_size = u32::try_from(self.buffer.len())
            .map_err(|_| ResponseWriteError::FieldTooLarge("response letter"))?;
        writer
            .write_all(&letter_size.to_be_bytes())
            .await
            .map_err(ResponseWriteError::Io)?;
        writer
            .write_all(&self.buffer)
            .await
            .map_err(ResponseWriteError::Io)?;
        Ok(())
    }

    /// Writes `[body_size][response_type][error]`; the caller appends the
    /// `body_size` bytes of body.
    fn write_header(&mut self, response_type: ResponseType, error: u8, body_size: u32) {
        self.buffer.extend_from_slice(&body_size.to_be_bytes());
        self.buffer.push(response_type.into());
        self.buffer.push(error);
    }

    /// Writes a successful empty-body response (`error = OK`, `body_size = 0`).
    fn write_empty(&mut self, response_type: ResponseType) {
        self.write_header(response_type, ResponseError::Ok.into(), 0);
    }

    /// Writes an error response: no body, just the error byte.
    fn write_error(&mut self, response_type: ResponseType, error: ResponseError) {
        self.write_header(response_type, error.into(), 0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_zero_payload_response() {
        // A successful Put carries only the OK error byte, so the body is empty
        // and body_size = 0: [u32 body_size][type][error].
        let mut encoder = ResponseEncoder::new();
        encoder
            .push(Ok(ResponseOK::Put), ResponseType::Put)
            .unwrap();
        assert_eq!(encoder.into_inner(), [0, 0, 0, 0, 1, 0]);
    }

    #[test]
    fn encodes_error_response_without_body() {
        // An error response has an empty body: [u32 0][response_type][error].
        let mut encoder = ResponseEncoder::new();
        encoder
            .push(Err(ResponseError::Internal), ResponseType::Get)
            .unwrap();
        assert_eq!(encoder.into_inner(), [0, 0, 0, 0, 0, 2]);
    }

    #[test]
    fn encodes_get_response_with_message() {
        // body_size = 4 (message size) + 3 (message) = 7.
        let mut encoder = ResponseEncoder::new();
        encoder
            .push(Ok(ResponseOK::Get(vec![1, 2, 255])), ResponseType::Get)
            .unwrap();
        assert_eq!(
            encoder.into_inner(),
            [0, 0, 0, 7, 0, 0, 0, 0, 0, 3, 1, 2, 255]
        );
    }

    #[test]
    fn encodes_topic_meta_response() {
        let meta = TopicMetadata {
            topic_name: "events".to_owned(),
            segment_max_size: 1024,
            max_size: 4096,
            retention_message_time: 3600,
        };
        let mut encoder = ResponseEncoder::new();
        encoder
            .push(
                Ok(ResponseOK::GetTopicMeta(meta)),
                ResponseType::GetTopicMeta,
            )
            .unwrap();
        assert_eq!(
            encoder.into_inner(),
            [
                0, 0, 0, 22, 3, 0, // body size, response type, error
                0, 0, 0, 6, b'e', b'v', b'e', b'n', b't', b's', // topic name
                0, 0, 4, 0, // segment_max_size = 1024
                0, 0, 16, 0, // max_size = 4096
                0, 0, 14, 16, // retention_message_time = 3600
            ]
        );
    }
}
