use std::{error::Error, fmt, time::Duration};

use tokio::io::{AsyncRead, AsyncReadExt};

const GET_REQUEST_TYPE: u8 = 0;
const PUT_REQUEST_TYPE: u8 = 1;
const REQUEST_HEADER_SIZE: usize = 5;

pub enum Request<'a> {
    Get {
        topic_name: &'a str,
        offset: u32,
    },
    Put {
        topic_name: &'a str,
        message: &'a [u8],
    },
}

#[derive(Debug)]
pub enum RequestParseError {
    Truncated,
    InvalidBodySize,
    UnknownRequestType(u8),
    InvalidTopicName(std::str::Utf8Error),
    Io(std::io::Error),
    DeadlineExceeded,
}

impl fmt::Display for RequestParseError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Truncated => write!(formatter, "request is truncated"),
            Self::InvalidBodySize => write!(formatter, "request body size is invalid"),
            Self::UnknownRequestType(request_type) => {
                write!(formatter, "unknown request type: {request_type}")
            }
            Self::InvalidTopicName(error) => write!(formatter, "invalid topic name: {error}"),
            Self::Io(error) => write!(formatter, "failed to read request: {error}"),
            Self::DeadlineExceeded => write!(formatter, "request deadline exceeded"),
        }
    }
}

impl Error for RequestParseError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::InvalidTopicName(error) => Some(error),
            _ => None,
        }
    }
}

impl From<std::io::Error> for RequestParseError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum RequestEncodeError {
    FieldTooLarge(&'static str),
}

impl fmt::Display for RequestEncodeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FieldTooLarge(field) => write!(formatter, "{field} is too large"),
        }
    }
}

impl Error for RequestEncodeError {}

impl<'a> Request<'a> {
    pub async fn read_from<R>(
        stream: &mut R,
        deadline: Duration,
        buffer: &'a mut Vec<u8>,
    ) -> Result<Self, RequestParseError>
    where
        R: AsyncRead + Unpin,
    {
        buffer.clear();
        buffer
            .try_reserve_exact(4)
            .map_err(|_| RequestParseError::InvalidBodySize)?;
        buffer.resize(4, 0);

        // The header deliberately has no deadline: an idle keep-alive connection
        // is allowed to wait indefinitely for the next request.
        stream
            .read_exact(&mut buffer[..4])
            .await
            .map_err(map_read_error)?;
        let body_size = u32::from_be_bytes(buffer[..4].try_into().unwrap()) as usize;
        let request_size = REQUEST_HEADER_SIZE
            .checked_add(body_size)
            .ok_or(RequestParseError::InvalidBodySize)?;

        let body_and_type_size = body_size
            .checked_add(1)
            .ok_or(RequestParseError::InvalidBodySize)?;
        buffer
            .try_reserve_exact(body_and_type_size)
            .map_err(|_| RequestParseError::InvalidBodySize)?;
        buffer.resize(request_size, 0);

        // Read the rest with a reading timeout.
        tokio::time::timeout(deadline, stream.read_exact(&mut buffer[4..]))
            .await
            .map_err(|_| RequestParseError::DeadlineExceeded)?
            .map_err(map_read_error)?;

        Self::try_from(buffer.as_slice())
    }
}

impl<'a> TryFrom<&'a [u8]> for Request<'a> {
    type Error = RequestParseError;

    fn try_from(bytes: &'a [u8]) -> Result<Self, Self::Error> {
        if bytes.len() < REQUEST_HEADER_SIZE {
            return Err(RequestParseError::Truncated);
        }

        let body_size = u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize;
        let expected_size = REQUEST_HEADER_SIZE
            .checked_add(body_size)
            .ok_or(RequestParseError::InvalidBodySize)?;
        if bytes.len() != expected_size {
            return Err(if bytes.len() < expected_size {
                RequestParseError::Truncated
            } else {
                RequestParseError::InvalidBodySize
            });
        }

        let request_type = bytes[4];
        if !matches!(request_type, GET_REQUEST_TYPE | PUT_REQUEST_TYPE) {
            return Err(RequestParseError::UnknownRequestType(request_type));
        }

        let body = &bytes[REQUEST_HEADER_SIZE..];
        let topic_size = read_u32(body, 0)? as usize;
        let topic_start: usize = 4;
        let topic_end = topic_start
            .checked_add(topic_size)
            .ok_or(RequestParseError::InvalidBodySize)?;
        let topic = body
            .get(topic_start..topic_end)
            .ok_or(RequestParseError::Truncated)?;
        let topic_name = std::str::from_utf8(topic).map_err(RequestParseError::InvalidTopicName)?;

        match request_type {
            GET_REQUEST_TYPE => {
                let offset = read_u32(body, topic_end)?;
                if topic_end.checked_add(4) != Some(body.len()) {
                    return Err(RequestParseError::InvalidBodySize);
                }
                Ok(Self::Get { topic_name, offset })
            }
            PUT_REQUEST_TYPE => {
                let message_size = read_u32(body, topic_end)? as usize;
                let message_start = topic_end
                    .checked_add(4)
                    .ok_or(RequestParseError::InvalidBodySize)?;
                let message_end = message_start
                    .checked_add(message_size)
                    .ok_or(RequestParseError::InvalidBodySize)?;
                if message_end != body.len() {
                    return Err(if message_end > body.len() {
                        RequestParseError::Truncated
                    } else {
                        RequestParseError::InvalidBodySize
                    });
                }
                Ok(Self::Put {
                    topic_name,
                    message: &body[message_start..message_end],
                })
            }
            request_type => Err(RequestParseError::UnknownRequestType(request_type)),
        }
    }
}

impl<'a> TryFrom<&Request<'a>> for Vec<u8> {
    type Error = RequestEncodeError;

    fn try_from(request: &Request<'a>) -> Result<Self, Self::Error> {
        let (request_type, topic_name, trailing_size) = match request {
            Request::Get { topic_name, .. } => (GET_REQUEST_TYPE, *topic_name, 4usize),
            Request::Put {
                topic_name,
                message,
            } => (PUT_REQUEST_TYPE, *topic_name, 4usize + message.len()),
        };
        let topic_size = u32::try_from(topic_name.len())
            .map_err(|_| RequestEncodeError::FieldTooLarge("topic name"))?;
        let body_size = 4usize
            .checked_add(topic_name.len())
            .and_then(|size| size.checked_add(trailing_size))
            .ok_or(RequestEncodeError::FieldTooLarge("request body"))?;
        let body_size = u32::try_from(body_size)
            .map_err(|_| RequestEncodeError::FieldTooLarge("request body"))?;

        let mut bytes = Vec::with_capacity(REQUEST_HEADER_SIZE + body_size as usize);
        bytes.extend_from_slice(&body_size.to_be_bytes());
        bytes.push(request_type);
        bytes.extend_from_slice(&topic_size.to_be_bytes());
        bytes.extend_from_slice(topic_name.as_bytes());

        match request {
            Request::Get { offset, .. } => bytes.extend_from_slice(&offset.to_be_bytes()),
            Request::Put { message, .. } => {
                let message_size = u32::try_from(message.len())
                    .map_err(|_| RequestEncodeError::FieldTooLarge("message"))?;
                bytes.extend_from_slice(&message_size.to_be_bytes());
                bytes.extend_from_slice(message);
            }
        }

        Ok(bytes)
    }
}

fn map_read_error(error: std::io::Error) -> RequestParseError {
    if error.kind() == std::io::ErrorKind::UnexpectedEof {
        RequestParseError::Truncated
    } else {
        RequestParseError::Io(error)
    }
}

fn read_u32(bytes: &[u8], offset: usize) -> Result<u32, RequestParseError> {
    let value = bytes
        .get(offset..offset + 4)
        .ok_or(RequestParseError::Truncated)?;
    Ok(u32::from_be_bytes(value.try_into().unwrap()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn get_round_trips() {
        let request = Request::Get {
            topic_name: "events",
            offset: 42,
        };
        let bytes: Vec<u8> = (&request).try_into().unwrap();

        assert_eq!(
            bytes,
            [
                0, 0, 0, 14, 0, // body size and request type
                0, 0, 0, 6, b'e', b'v', b'e', b'n', b't', b's', 0, 0, 0, 42,
            ]
        );
        match Request::try_from(bytes.as_slice()).unwrap() {
            Request::Get { topic_name, offset } => {
                assert_eq!(topic_name, "events");
                assert_eq!(offset, 42);
            }
            Request::Put { .. } => panic!("expected get request"),
        }
    }

    #[test]
    fn put_round_trips_binary_message() {
        let request = Request::Put {
            topic_name: "events",
            message: &[0, 1, 255],
        };
        let bytes: Vec<u8> = (&request).try_into().unwrap();

        match Request::try_from(bytes.as_slice()).unwrap() {
            Request::Put {
                topic_name,
                message,
            } => {
                assert_eq!(topic_name, "events");
                assert_eq!(message, [0, 1, 255]);
            }
            Request::Get { .. } => panic!("expected put request"),
        }
    }

    #[test]
    fn rejects_unknown_request_type() {
        assert!(matches!(
            Request::try_from(&[0, 0, 0, 0, 2][..]),
            Err(RequestParseError::UnknownRequestType(2))
        ));
    }
}
