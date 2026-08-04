#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    pub offset: u32,
    pub payload: Vec<u8>,
}
