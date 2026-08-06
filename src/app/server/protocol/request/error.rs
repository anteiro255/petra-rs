use std::{error::Error, fmt};

// Parse error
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

// Encode error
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
