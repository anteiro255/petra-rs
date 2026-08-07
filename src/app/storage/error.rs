#[derive(Debug)]
pub enum GetError {
    LockPoisoned,
    Io(std::io::Error),
    CorruptTopic(String),
}

impl std::fmt::Display for GetError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::LockPoisoned => write!(formatter, "storage lock is poisoned"),
            Self::Io(error) => write!(formatter, "storage I/O error: {error}"),
            Self::CorruptTopic(topic) => write!(formatter, "corrupt topic log: {topic}"),
        }
    }
}
impl std::error::Error for GetError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

#[derive(Debug)]
pub enum PutError {
    InvalidTopicName,
    TopicNameTooLong,
    MessageTooLarge,
    LockPoisoned,
    Io(std::io::Error),
    OffsetExhausted,
}

impl std::fmt::Display for PutError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidTopicName => write!(formatter, "topic name is invalid"),
            Self::TopicNameTooLong => write!(formatter, "topic name is too long"),
            Self::MessageTooLarge => write!(formatter, "message is too large"),
            Self::LockPoisoned => write!(formatter, "storage lock is poisoned"),
            Self::Io(error) => write!(formatter, "storage I/O error: {error}"),
            Self::OffsetExhausted => write!(formatter, "topic offset space is exhausted"),
        }
    }
}
impl std::error::Error for PutError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

#[derive(Debug)]
pub enum InitError {
    Io(std::io::Error),
    CorruptTopic(String),
}
impl std::fmt::Display for InitError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(error) => write!(formatter, "failed to initialize storage: {error}"),
            Self::CorruptTopic(topic) => write!(formatter, "corrupt topic log: {topic}"),
        }
    }
}
impl std::error::Error for InitError {}
