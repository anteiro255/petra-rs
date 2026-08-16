use std::error::Error;
use std::fmt;

#[derive(Debug)]
pub enum InitError {
    Io(std::io::Error),
    CorruptTopic(String),
}
impl fmt::Display for InitError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(formatter, "failed to initialize storage: {error}"),
            Self::CorruptTopic(topic) => write!(formatter, "corrupt topic log: {topic}"),
        }
    }
}
impl Error for InitError {}
