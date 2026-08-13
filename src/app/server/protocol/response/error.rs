use std::{error::Error, fmt};

// Parse error
#[derive(Debug, PartialEq, Eq)]
pub enum ResponseParseError {
    Truncated,
    InvalidBodySize,
    UnknownResponseType(u8),
    InvalidBoolean(u8),
    InvalidTopicName(std::str::Utf8Error),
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
            Self::InvalidTopicName(error) => write!(formatter, "invalid topic name: {error}"),
        }
    }
}
impl Error for ResponseParseError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::InvalidTopicName(error) => Some(error),
            _ => None,
        }
    }
}

// Write error
#[derive(Debug)]
pub enum ResponseWriteError {
    FieldTooLarge(&'static str),
    OperationFailed(String),
    Io(std::io::Error),
}
impl fmt::Display for ResponseWriteError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FieldTooLarge(field) => write!(formatter, "{field} is too large"),
            Self::OperationFailed(error) => write!(formatter, "operation failed: {error}"),
            Self::Io(error) => write!(formatter, "failed to write response: {error}"),
        }
    }
}
impl Error for ResponseWriteError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::FieldTooLarge(_) | Self::OperationFailed(_) => None,
        }
    }
}
