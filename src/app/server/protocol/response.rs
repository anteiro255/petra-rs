use crate::app::storage::TopicMetadata;
use crate::app::storage::error::{
    CreateTopicError, DeleteTopicError, GetError, GetTopicMetaError, PutError,
};
use num_enum::{IntoPrimitive, TryFromPrimitive};
use std::borrow::Cow;
use tokio::io::{AsyncWrite, AsyncWriteExt};

pub mod error;

use error::{ResponseParseError, ResponseWriteError};

const RESPONSE_HEADER_SIZE: usize = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq, IntoPrimitive, TryFromPrimitive)]
#[repr(u8)]
pub enum ResponseType {
    Get,
    Put,
    CreateTopic,
    GetTopicMeta,
    DeleteTopic,
}

#[derive(Debug)]
pub enum Response<'a> {
    Get(Result<Cow<'a, [u8]>, GetError>),
    Put(Result<(), PutError>),
    CreateTopic(Result<(), CreateTopicError>),
    GetTopicMeta(Result<TopicMetadata, GetTopicMetaError>),
    DeleteTopic(Result<(), DeleteTopicError>),
}

impl<'a> TryFrom<&'a [u8]> for Response<'a> {
    type Error = ResponseParseError;

    fn try_from(bytes: &'a [u8]) -> Result<Self, Self::Error> {
        if bytes.len() < RESPONSE_HEADER_SIZE {
            return Err(ResponseParseError::Truncated);
        }

        let body_size = u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize;
        let expected_size = RESPONSE_HEADER_SIZE
            .checked_add(body_size)
            .ok_or(ResponseParseError::InvalidBodySize)?;
        if bytes.len() != expected_size {
            return Err(if bytes.len() < expected_size {
                ResponseParseError::Truncated
            } else {
                ResponseParseError::InvalidBodySize
            });
        }

        let response_type = ResponseType::try_from(bytes[4])
            .map_err(|_| ResponseParseError::UnknownResponseType(bytes[4]))?;
        let body = &bytes[RESPONSE_HEADER_SIZE..];

        match response_type {
            ResponseType::Get => {
                let message_size = read_u32(body, 0)? as usize;
                let message_end = 4usize
                    .checked_add(message_size)
                    .ok_or(ResponseParseError::InvalidBodySize)?;
                if message_end != body.len() {
                    return Err(if message_end > body.len() {
                        ResponseParseError::Truncated
                    } else {
                        ResponseParseError::InvalidBodySize
                    });
                }
                Ok(Self::Get(Ok(Cow::Borrowed(&body[4..message_end]))))
            }
            ResponseType::Put => {
                if body.len() != 1 {
                    return Err(if body.is_empty() {
                        ResponseParseError::Truncated
                    } else {
                        ResponseParseError::InvalidBodySize
                    });
                }
                match body[0] {
                    0 | 1 => Ok(Self::Put(Ok(()))),
                    value => Err(ResponseParseError::InvalidBoolean(value)),
                }
            }
            ResponseType::CreateTopic => {
                if body.len() != 1 {
                    return Err(if body.is_empty() {
                        ResponseParseError::Truncated
                    } else {
                        ResponseParseError::InvalidBodySize
                    });
                }
                match body[0] {
                    0 | 1 => Ok(Self::CreateTopic(Ok(()))),
                    value => Err(ResponseParseError::InvalidBoolean(value)),
                }
            }
            ResponseType::GetTopicMeta => {
                let topic_name_size = read_u32(body, 0)? as usize;
                let topic_name_start: usize = 4;
                let topic_name_end = topic_name_start
                    .checked_add(topic_name_size)
                    .ok_or(ResponseParseError::InvalidBodySize)?;
                let topic_name = std::str::from_utf8(
                    body.get(topic_name_start..topic_name_end)
                        .ok_or(ResponseParseError::Truncated)?,
                )
                .map_err(ResponseParseError::InvalidTopicName)?
                .to_owned();
                let mut offset = topic_name_end;
                let segment_max_size = read_u32(body, offset)?;
                offset += 4;
                let max_size = read_u32(body, offset)?;
                offset += 4;
                let retention_message_time = read_u32(body, offset)?;
                offset += 4;
                if offset != body.len() {
                    return Err(if offset > body.len() {
                        ResponseParseError::Truncated
                    } else {
                        ResponseParseError::InvalidBodySize
                    });
                }
                Ok(Self::GetTopicMeta(Ok(TopicMetadata {
                    topic_name,
                    segment_max_size,
                    max_size,
                    retention_message_time,
                })))
            }
            ResponseType::DeleteTopic => {
                if body.len() != 1 {
                    return Err(if body.is_empty() {
                        ResponseParseError::Truncated
                    } else {
                        ResponseParseError::InvalidBodySize
                    });
                }
                match body[0] {
                    0 | 1 => Ok(Self::DeleteTopic(Ok(()))),
                    value => Err(ResponseParseError::InvalidBoolean(value)),
                }
            }
        }
    }
}

impl<'a> Response<'a> {
    pub async fn write_to<W>(&self, writer: &mut W) -> Result<(), ResponseWriteError>
    where
        W: AsyncWrite + Unpin,
    {
        match self {
            Self::Get(Ok(message)) => {
                let message_size = u32::try_from(message.len())
                    .map_err(|_| ResponseWriteError::FieldTooLarge("message"))?;
                let body_size = 4u32
                    .checked_add(message_size)
                    .ok_or(ResponseWriteError::FieldTooLarge("response body"))?;
                let mut header = [0u8; 9];
                header[..4].copy_from_slice(&body_size.to_be_bytes());
                header[4] = ResponseType::Get.into();
                header[5..].copy_from_slice(&message_size.to_be_bytes());
                writer
                    .write_all(&header)
                    .await
                    .map_err(ResponseWriteError::Io)?;
                writer
                    .write_all(message.as_ref())
                    .await
                    .map_err(ResponseWriteError::Io)?;
            }
            Self::Put(Ok(())) => {
                writer
                    .write_all(&[0, 0, 0, 1, ResponseType::Put.into(), 1])
                    .await
                    .map_err(ResponseWriteError::Io)?;
            }
            Self::CreateTopic(Ok(())) => {
                writer
                    .write_all(&[0, 0, 0, 1, ResponseType::CreateTopic.into(), 1])
                    .await
                    .map_err(ResponseWriteError::Io)?;
            }
            Self::GetTopicMeta(Ok(meta)) => {
                let topic_name_size = u32::try_from(meta.topic_name.len())
                    .map_err(|_| ResponseWriteError::FieldTooLarge("topic name"))?;
                let body_size = 4u32
                    .checked_add(topic_name_size)
                    .and_then(|size| size.checked_add(12))
                    .ok_or(ResponseWriteError::FieldTooLarge("response body"))?;
                let mut header = [0u8; 9];
                header[..4].copy_from_slice(&body_size.to_be_bytes());
                header[4] = ResponseType::GetTopicMeta.into();
                header[5..].copy_from_slice(&topic_name_size.to_be_bytes());
                writer
                    .write_all(&header)
                    .await
                    .map_err(ResponseWriteError::Io)?;
                writer
                    .write_all(meta.topic_name.as_bytes())
                    .await
                    .map_err(ResponseWriteError::Io)?;
                writer
                    .write_all(&meta.segment_max_size.to_be_bytes())
                    .await
                    .map_err(ResponseWriteError::Io)?;
                writer
                    .write_all(&meta.max_size.to_be_bytes())
                    .await
                    .map_err(ResponseWriteError::Io)?;
                writer
                    .write_all(&meta.retention_message_time.to_be_bytes())
                    .await
                    .map_err(ResponseWriteError::Io)?;
            }
            Self::DeleteTopic(Ok(())) => {
                writer
                    .write_all(&[0, 0, 0, 1, ResponseType::DeleteTopic.into(), 1])
                    .await
                    .map_err(ResponseWriteError::Io)?;
            }
            Self::Get(Err(error)) => {
                return Err(ResponseWriteError::OperationFailed(error.to_string()));
            }
            Self::Put(Err(error)) => {
                return Err(ResponseWriteError::OperationFailed(error.to_string()));
            }
            Self::CreateTopic(Err(error)) => {
                return Err(ResponseWriteError::OperationFailed(error.to_string()));
            }
            Self::GetTopicMeta(Err(error)) => {
                return Err(ResponseWriteError::OperationFailed(error.to_string()));
            }
            Self::DeleteTopic(Err(error)) => {
                return Err(ResponseWriteError::OperationFailed(error.to_string()));
            }
        }
        Ok(())
    }
}

fn read_u32(bytes: &[u8], offset: usize) -> Result<u32, ResponseParseError> {
    let end = offset
        .checked_add(4)
        .ok_or(ResponseParseError::InvalidBodySize)?;
    let value = bytes
        .get(offset..end)
        .ok_or(ResponseParseError::Truncated)?;
    Ok(u32::from_be_bytes(value.try_into().unwrap()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::duplex;

    #[test]
    fn get_response_round_trips() {
        let bytes = [0, 0, 0, 7, 0, 0, 0, 0, 3, 1, 2, 255];
        match Response::try_from(&bytes[..]).unwrap() {
            Response::Get(Ok(message)) => assert_eq!(message.as_ref(), [1, 2, 255]),
            _ => panic!("expected successful get response"),
        }
    }

    #[test]
    fn put_response_round_trips() {
        let bytes = [0, 0, 0, 1, 1, 1];
        assert!(matches!(
            Response::try_from(&bytes[..]).unwrap(),
            Response::Put(Ok(()))
        ));
    }

    #[test]
    fn create_topic_response_round_trips() {
        let bytes = [0, 0, 0, 1, 2, 1];
        assert!(matches!(
            Response::try_from(&bytes[..]).unwrap(),
            Response::CreateTopic(Ok(()))
        ));
    }

    #[test]
    fn get_topic_meta_response_round_trips() {
        let bytes = [
            0, 0, 0, 22, 3, // body size and response type
            0, 0, 0, 6, b'e', b'v', b'e', b'n', b't', b's', // topic name
            0, 0, 4, 0, // segment_max_size = 1024
            0, 0, 16, 0, // max_size = 4096
            0, 0, 14, 16, // retention_message_time = 3600
        ];
        match Response::try_from(&bytes[..]).unwrap() {
            Response::GetTopicMeta(Ok(meta)) => {
                assert_eq!(meta.topic_name, "events");
                assert_eq!(meta.segment_max_size, 1024);
                assert_eq!(meta.max_size, 4096);
                assert_eq!(meta.retention_message_time, 3600);
            }
            _ => panic!("expected get topic meta response"),
        }
    }

    #[test]
    fn delete_topic_response_round_trips() {
        let bytes = [0, 0, 0, 1, 4, 1];
        assert!(matches!(
            Response::try_from(&bytes[..]).unwrap(),
            Response::DeleteTopic(Ok(()))
        ));
    }

    #[tokio::test]
    async fn writes_response_without_allocating_frame() {
        let (mut writer, mut reader) = duplex(64);
        Response::Put(Ok(())).write_to(&mut writer).await.unwrap();
        let mut bytes = [0u8; 6];
        tokio::io::AsyncReadExt::read_exact(&mut reader, &mut bytes)
            .await
            .unwrap();
        assert_eq!(bytes, [0, 0, 0, 1, 1, 1]);
    }
}
