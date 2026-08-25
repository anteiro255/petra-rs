use num_enum::{IntoPrimitive, TryFromPrimitive};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt};

pub mod error;

const REQUEST_HEADER_SIZE: usize = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq, IntoPrimitive, TryFromPrimitive)]
#[repr(u8)]
pub enum RequestType {
    Get,
    Put,
    CreateTopic,
    GetTopicMeta,
    DeleteTopic,
    GetTopics,
}

pub enum Request<'a> {
    Get {
        topic_name: &'a str,
        offset: u32,
    },
    Put {
        topic_name: &'a str,
        message: &'a [u8],
    },
    CreateTopic {
        topic_name: &'a str,
        segment_max_size: u32,
        max_size: u32,
        retention_message_time: u32,
    },
    GetTopicMeta {
        topic_name: &'a str,
    },
    DeleteTopic {
        topic_name: &'a str,
    },
    /// List every topic name currently known to the broker.
    GetTopics,
}

impl<'a> Request<'a> {
    pub async fn read_from<R>(
        stream: &mut R,
        deadline: Duration,
        buffer: &'a mut Vec<u8>,
    ) -> Result<Self, error::RequestParseError>
    where
        R: AsyncRead + Unpin,
    {
        buffer.clear();
        buffer
            .try_reserve_exact(4)
            .map_err(|_| error::RequestParseError::InvalidBodySize)?;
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
            .ok_or(error::RequestParseError::InvalidBodySize)?;

        let body_and_type_size = body_size
            .checked_add(1)
            .ok_or(error::RequestParseError::InvalidBodySize)?;
        buffer
            .try_reserve_exact(body_and_type_size)
            .map_err(|_| error::RequestParseError::InvalidBodySize)?;
        buffer.resize(request_size, 0);

        // Read the rest with a reading timeout.
        tokio::time::timeout(deadline, stream.read_exact(&mut buffer[4..]))
            .await
            .map_err(|_| error::RequestParseError::DeadlineExceeded)?
            .map_err(map_read_error)?;

        Self::try_from(buffer.as_slice())
    }
}

impl<'a> TryFrom<&'a [u8]> for Request<'a> {
    type Error = error::RequestParseError;

    fn try_from(bytes: &'a [u8]) -> Result<Self, Self::Error> {
        if bytes.len() < REQUEST_HEADER_SIZE {
            return Err(error::RequestParseError::Truncated);
        }

        let body_size = u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize;
        let expected_size = REQUEST_HEADER_SIZE
            .checked_add(body_size)
            .ok_or(error::RequestParseError::InvalidBodySize)?;
        if bytes.len() != expected_size {
            return Err(if bytes.len() < expected_size {
                error::RequestParseError::Truncated
            } else {
                error::RequestParseError::InvalidBodySize
            });
        }

        let request_type = RequestType::try_from(bytes[4])
            .map_err(|_| error::RequestParseError::UnknownRequestType(bytes[4]))?;

        let body = &bytes[REQUEST_HEADER_SIZE..];

        // GetTopics has an empty body (no topic name field).
        if request_type == RequestType::GetTopics {
            if !body.is_empty() {
                return Err(error::RequestParseError::InvalidBodySize);
            }
            return Ok(Self::GetTopics);
        }

        let topic_size = read_u32(body, 0)? as usize;
        let topic_start: usize = 4;
        let topic_end = topic_start
            .checked_add(topic_size)
            .ok_or(error::RequestParseError::InvalidBodySize)?;
        let topic = body
            .get(topic_start..topic_end)
            .ok_or(error::RequestParseError::Truncated)?;
        let topic_name =
            std::str::from_utf8(topic).map_err(error::RequestParseError::InvalidTopicName)?;

        match request_type {
            RequestType::Get => {
                let offset = read_u32(body, topic_end)?;
                if topic_end.checked_add(4) != Some(body.len()) {
                    return Err(error::RequestParseError::InvalidBodySize);
                }
                Ok(Self::Get { topic_name, offset })
            }
            RequestType::Put => {
                let message_size = read_u32(body, topic_end)? as usize;
                let message_start = topic_end
                    .checked_add(4)
                    .ok_or(error::RequestParseError::InvalidBodySize)?;
                let message_end = message_start
                    .checked_add(message_size)
                    .ok_or(error::RequestParseError::InvalidBodySize)?;
                if message_end != body.len() {
                    return Err(if message_end > body.len() {
                        error::RequestParseError::Truncated
                    } else {
                        error::RequestParseError::InvalidBodySize
                    });
                }
                Ok(Self::Put {
                    topic_name,
                    message: &body[message_start..message_end],
                })
            }
            RequestType::CreateTopic => {
                let mut offset = topic_end;
                let segment_max_size = read_u32(body, offset)?;
                offset += 4;
                let max_size = read_u32(body, offset)?;
                offset += 4;
                let retention_message_time = read_u32(body, offset)?;
                offset += 4;
                if offset != body.len() {
                    return Err(error::RequestParseError::InvalidBodySize);
                }
                Ok(Self::CreateTopic {
                    topic_name,
                    segment_max_size,
                    max_size,
                    retention_message_time,
                })
            }
            RequestType::GetTopicMeta => {
                if topic_end != body.len() {
                    return Err(error::RequestParseError::InvalidBodySize);
                }
                Ok(Self::GetTopicMeta { topic_name })
            }
            RequestType::DeleteTopic => {
                if topic_end != body.len() {
                    return Err(error::RequestParseError::InvalidBodySize);
                }
                Ok(Self::DeleteTopic { topic_name })
            }
        }
    }
}

impl<'a> TryFrom<&Request<'a>> for Vec<u8> {
    type Error = error::RequestEncodeError;

    fn try_from(request: &Request<'a>) -> Result<Self, Self::Error> {
        if matches!(request, Request::GetTopics) {
            let mut bytes = Vec::with_capacity(REQUEST_HEADER_SIZE);
            bytes.extend_from_slice(&0u32.to_be_bytes());
            bytes.push(RequestType::GetTopics.into());
            return Ok(bytes);
        }

        let (request_type, topic_name, trailing_size) = match request {
            Request::Get { topic_name, .. } => (RequestType::Get, *topic_name, 4usize),
            Request::Put {
                topic_name,
                message,
            } => (RequestType::Put, *topic_name, 4usize + message.len()),
            Request::CreateTopic { topic_name, .. } => {
                (RequestType::CreateTopic, *topic_name, 12usize)
            }
            Request::GetTopicMeta { topic_name } => {
                (RequestType::GetTopicMeta, *topic_name, 0usize)
            }
            Request::DeleteTopic { topic_name } => (RequestType::DeleteTopic, *topic_name, 0usize),
            Request::GetTopics => unreachable!("handled above"),
        };
        let topic_size = u32::try_from(topic_name.len())
            .map_err(|_| error::RequestEncodeError::FieldTooLarge("topic name"))?;
        let body_size = 4usize
            .checked_add(topic_name.len())
            .and_then(|size| size.checked_add(trailing_size))
            .ok_or(error::RequestEncodeError::FieldTooLarge("request body"))?;
        let body_size = u32::try_from(body_size)
            .map_err(|_| error::RequestEncodeError::FieldTooLarge("request body"))?;

        let mut bytes = Vec::with_capacity(REQUEST_HEADER_SIZE + body_size as usize);
        bytes.extend_from_slice(&body_size.to_be_bytes());
        bytes.push(request_type.into());
        bytes.extend_from_slice(&topic_size.to_be_bytes());
        bytes.extend_from_slice(topic_name.as_bytes());

        match request {
            Request::Get { offset, .. } => bytes.extend_from_slice(&offset.to_be_bytes()),
            Request::Put { message, .. } => {
                let message_size = u32::try_from(message.len())
                    .map_err(|_| error::RequestEncodeError::FieldTooLarge("message"))?;
                bytes.extend_from_slice(&message_size.to_be_bytes());
                bytes.extend_from_slice(message);
            }
            Request::CreateTopic {
                segment_max_size,
                max_size,
                retention_message_time,
                ..
            } => {
                bytes.extend_from_slice(&segment_max_size.to_be_bytes());
                bytes.extend_from_slice(&max_size.to_be_bytes());
                bytes.extend_from_slice(&retention_message_time.to_be_bytes());
            }
            Request::GetTopicMeta { .. } | Request::DeleteTopic { .. } | Request::GetTopics => {}
        }

        Ok(bytes)
    }
}

fn map_read_error(error: std::io::Error) -> error::RequestParseError {
    if error.kind() == std::io::ErrorKind::UnexpectedEof {
        error::RequestParseError::Truncated
    } else {
        error::RequestParseError::Io(error)
    }
}

fn read_u32(bytes: &[u8], offset: usize) -> Result<u32, error::RequestParseError> {
    let value = bytes
        .get(offset..offset + 4)
        .ok_or(error::RequestParseError::Truncated)?;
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
            _ => panic!("expected get request"),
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
            _ => panic!("expected put request"),
        }
    }

    #[test]
    fn create_topic_round_trips() {
        let request = Request::CreateTopic {
            topic_name: "events",
            segment_max_size: 1024,
            max_size: 4096,
            retention_message_time: 3600,
        };
        let bytes: Vec<u8> = (&request).try_into().unwrap();

        match Request::try_from(bytes.as_slice()).unwrap() {
            Request::CreateTopic {
                topic_name,
                segment_max_size,
                max_size,
                retention_message_time,
            } => {
                assert_eq!(topic_name, "events");
                assert_eq!(segment_max_size, 1024);
                assert_eq!(max_size, 4096);
                assert_eq!(retention_message_time, 3600);
            }
            _ => panic!("expected create topic request"),
        }
    }

    #[test]
    fn get_topic_meta_round_trips() {
        let request = Request::GetTopicMeta {
            topic_name: "events",
        };
        let bytes: Vec<u8> = (&request).try_into().unwrap();

        match Request::try_from(bytes.as_slice()).unwrap() {
            Request::GetTopicMeta { topic_name } => assert_eq!(topic_name, "events"),
            _ => panic!("expected get topic meta request"),
        }
    }

    #[test]
    fn delete_topic_round_trips() {
        let request = Request::DeleteTopic {
            topic_name: "events",
        };
        let bytes: Vec<u8> = (&request).try_into().unwrap();

        match Request::try_from(bytes.as_slice()).unwrap() {
            Request::DeleteTopic { topic_name } => assert_eq!(topic_name, "events"),
            _ => panic!("expected delete topic request"),
        }
    }

    #[test]
    fn rejects_unknown_request_type() {
        assert!(matches!(
            Request::try_from(&[0, 0, 0, 0, 6][..]),
            Err(error::RequestParseError::UnknownRequestType(6))
        ));
    }
}
