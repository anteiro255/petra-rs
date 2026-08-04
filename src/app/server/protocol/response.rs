use std::{borrow::Cow, error::Error, fmt};

use num_enum::{IntoPrimitive, TryFromPrimitive};
use tokio::io::{AsyncWrite, AsyncWriteExt};

const RESPONSE_HEADER_SIZE: usize = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq, IntoPrimitive, TryFromPrimitive)]
#[repr(u8)]
pub enum ResponseType {
    Get, // Response to the Get request
    Put, // Response to the Put request
}

#[derive(Debug, PartialEq, Eq)]
pub enum Response<'a> {
    Get { message: Cow<'a, [u8]> },
    Put { ok: bool },
}

#[derive(Debug, PartialEq, Eq)]
pub enum ResponseParseError {
    Truncated,
    InvalidBodySize,
    UnknownResponseType(u8),
    InvalidBoolean(u8),
}

impl fmt::Display for ResponseParseError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Truncated => write!(formatter, "response is truncated"),
            Self::InvalidBodySize => write!(formatter, "response body size is invalid"),
            Self::UnknownResponseType(response_type) => {
                write!(formatter, "unknown response type: {response_type}")
            }
            Self::InvalidBoolean(value) => write!(formatter, "invalid boolean value: {value}"),
        }
    }
}

impl Error for ResponseParseError {}

#[derive(Debug)]
pub enum ResponseWriteError {
    FieldTooLarge(&'static str),
    Io(std::io::Error),
}

impl fmt::Display for ResponseWriteError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FieldTooLarge(field) => write!(formatter, "{field} is too large"),
            Self::Io(error) => write!(formatter, "failed to write response: {error}"),
        }
    }
}

impl Error for ResponseWriteError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::FieldTooLarge(_) => None,
        }
    }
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
                let message_start: usize = 4;
                let message_end = message_start
                    .checked_add(message_size)
                    .ok_or(ResponseParseError::InvalidBodySize)?;
                if message_end != body.len() {
                    return Err(if message_end > body.len() {
                        ResponseParseError::Truncated
                    } else {
                        ResponseParseError::InvalidBodySize
                    });
                }
                Ok(Self::Get {
                    message: Cow::Borrowed(&body[message_start..message_end]),
                })
            }
            ResponseType::Put => {
                let value = *body.first().ok_or(ResponseParseError::Truncated)?;
                if body.len() != 1 {
                    return Err(ResponseParseError::InvalidBodySize);
                }
                let ok = match value {
                    0 => false,
                    1 => true,
                    value => return Err(ResponseParseError::InvalidBoolean(value)),
                };
                Ok(Self::Put { ok })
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
            Self::Get { message } => {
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
            Self::Put { ok } => {
                let mut response = [0u8; 6];
                response[..4].copy_from_slice(&1u32.to_be_bytes());
                response[4] = ResponseType::Put.into();
                response[5] = u8::from(*ok);
                writer
                    .write_all(&response)
                    .await
                    .map_err(ResponseWriteError::Io)?;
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
        let bytes = [
            0, 0, 0, 7, 0, // body size and response type
            0, 0, 0, 3, 1, 2, 255,
        ];

        match Response::try_from(&bytes[..]).unwrap() {
            Response::Get { message } => assert_eq!(message.as_ref(), [1, 2, 255]),
            Response::Put { .. } => panic!("expected get response"),
        }
    }

    #[test]
    fn put_response_round_trips() {
        let bytes = [0, 0, 0, 1, 1, 1];

        match Response::try_from(&bytes[..]).unwrap() {
            Response::Put { ok } => assert!(ok),
            Response::Get { .. } => panic!("expected put response"),
        }
    }

    #[tokio::test]
    async fn writes_response_without_allocating_frame() {
        let (mut writer, mut reader) = duplex(64);
        Response::Put { ok: true }
            .write_to(&mut writer)
            .await
            .unwrap();

        let mut bytes = [0u8; 6];
        tokio::io::AsyncReadExt::read_exact(&mut reader, &mut bytes)
            .await
            .unwrap();
        assert_eq!(bytes, [0, 0, 0, 1, 1, 1]);
    }
}
