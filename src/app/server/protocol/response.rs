use crate::app::storage::error::{GetError, PutError};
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
}

#[derive(Debug, PartialEq, Eq)]
pub enum Response<'a> {
    Get(Result<Cow<'a, [u8]>, GetError>),
    Put(Result<(), PutError>),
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
            Self::Get(Err(error)) => {
                return Err(ResponseWriteError::OperationFailed(error.to_string()));
            }
            Self::Put(Err(error)) => {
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
