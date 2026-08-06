#[derive(Debug, PartialEq, Eq)]
pub enum GetError {
    LockPoisoned,
}

impl std::fmt::Display for GetError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::LockPoisoned => write!(formatter, "storage lock is poisoned"),
        }
    }
}

impl std::error::Error for GetError {}

#[derive(Debug, PartialEq, Eq)]
pub enum PutError {
    TopicNameTooLong,
    MessageTooLarge,
    LockPoisoned,
    OffsetExhausted,
}

impl std::fmt::Display for PutError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TopicNameTooLong => write!(formatter, "topic name is too long"),
            Self::MessageTooLarge => write!(formatter, "message is too large"),
            Self::LockPoisoned => write!(formatter, "storage lock is poisoned"),
            Self::OffsetExhausted => write!(formatter, "topic offset space is exhausted"),
        }
    }
}

impl std::error::Error for PutError {}
