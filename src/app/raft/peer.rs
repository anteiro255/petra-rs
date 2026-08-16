use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{Mutex, mpsc};
use tokio::time::timeout;

use super::rpc::Message;

/// How long to wait for a peer RPC round-trip before giving up.
const RPC_TIMEOUT: Duration = Duration::from_secs(2);

/// A connection to a single peer, used to send Raft RPCs.
///
/// A peer is identified by its node id. Messages are sent over a persistent
/// connection that is (re)established lazily on the first send and
/// re-established after a failure. The connection is shared (`Arc<Mutex<_>>`)
/// so that concurrent outbound tasks can multiplex over it; the Raft protocol
/// is strictly request/response, so at most one call is in flight at a time.
#[derive(Debug, Clone)]
pub struct Peer {
    pub node_id: u64,
    address: SocketAddr,
    stream: Arc<Mutex<Option<TcpStream>>>,
}

impl Peer {
    pub fn new(node_id: u64, address: SocketAddr) -> Self {
        Self {
            node_id,
            address,
            stream: Arc::new(Mutex::new(None)),
        }
    }

    /// Sends `message` to the peer and returns its reply.
    pub async fn call(&self, message: &Message) -> std::io::Result<Message> {
        let mut guard = self.stream.lock().await;
        if guard.is_none() {
            *guard = Some(TcpStream::connect(self.address).await?);
        }
        let result = send_and_receive(guard.as_mut().unwrap(), message).await;
        match result {
            Ok(reply) => Ok(reply),
            Err(error) => {
                // Drop the broken connection so the next call reconnects.
                *guard = None;
                Err(error)
            }
        }
    }
}

async fn send_and_receive(stream: &mut TcpStream, message: &Message) -> std::io::Result<Message> {
    let bytes = bincode::serialize(message).map_err(std::io::Error::other)?;
    let length = u32::try_from(bytes.len()).map_err(std::io::Error::other)?;
    stream.write_all(&length.to_be_bytes()).await?;
    stream.write_all(&bytes).await?;

    let mut length_buf = [0u8; 4];
    stream.read_exact(&mut length_buf).await?;
    let reply_length = u32::from_be_bytes(length_buf) as usize;
    let mut reply_buf = vec![0u8; reply_length];
    stream.read_exact(&mut reply_buf).await?;
    bincode::deserialize(&reply_buf).map_err(std::io::Error::other)
}

/// The set of peers a node talks to, keyed by node id.
#[derive(Debug, Default)]
pub struct Peers {
    peers: HashMap<u64, Peer>,
}

impl Peers {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add(&mut self, node_id: u64, address: SocketAddr) {
        self.peers.insert(node_id, Peer::new(node_id, address));
    }

    pub fn len(&self) -> usize {
        self.peers.len()
    }

    pub fn is_empty(&self) -> bool {
        self.peers.is_empty()
    }

    /// The node ids of all peers.
    pub fn peer_ids(&self) -> Vec<u64> {
        self.peers.keys().copied().collect()
    }

    /// Sends `message` to the peer with the given node id without waiting for
    /// the reply. The reply (or a connection failure) is delivered to the actor
    /// through `reply_tx` as a `Command::RpcReply`.
    pub fn send(
        &self,
        node_id: u64,
        message: Message,
        reply_tx: mpsc::UnboundedSender<super::Command>,
    ) {
        if let Some(peer) = self.peers.get(&node_id) {
            let peer = peer.clone();
            tokio::spawn(async move {
                let result = peer.call(&message).await;
                let reply = match result {
                    Ok(message) => message,
                    Err(error) => {
                        tracing::debug!(%error, peer = node_id, "raft RPC to a peer failed");
                        return;
                    }
                };
                let _ = reply_tx.send(super::Command::RpcReply {
                    peer_id: node_id,
                    message: reply,
                });
            });
        }
    }

    /// Sends `message` to every peer without waiting for the replies. Each
    /// reply is delivered to the actor through `reply_tx`.
    pub fn broadcast(&self, message: Message, reply_tx: mpsc::UnboundedSender<super::Command>) {
        for node_id in self.peer_ids() {
            self.send(node_id, message.clone(), reply_tx.clone());
        }
    }
}

/// The sender half of a reply channel: the actor sends the response to an
/// incoming RPC through it.
pub type ReplySender = mpsc::UnboundedSender<Message>;
/// The receiver half of a reply channel: the connection task awaits the reply
/// and writes it to the peer.
pub type ReplyReceiver = mpsc::UnboundedReceiver<Message>;

/// Reads a single RPC from `stream`, returning the message and a reply channel.
///
/// The caller (a connection task) owns the stream exclusively and continues to
/// read the next message after the reply to the current one has been written.
/// The Raft protocol is strictly request/response per connection, so replies
/// never interleave or need a shared stream.
pub async fn read_rpc(
    stream: &mut TcpStream,
) -> std::io::Result<(Message, (ReplySender, ReplyReceiver))> {
    let mut length_buf = [0u8; 4];
    timeout(RPC_TIMEOUT, stream.read_exact(&mut length_buf)).await??;
    let length = u32::from_be_bytes(length_buf) as usize;
    let mut buffer = vec![0u8; length];
    timeout(RPC_TIMEOUT, stream.read_exact(&mut buffer)).await??;
    let message = bincode::deserialize(&buffer).map_err(std::io::Error::other)?;
    Ok((message, mpsc::unbounded_channel()))
}

/// Writes `reply` to `stream` in the RPC framing: `[u32 length][bincode body]`.
pub async fn write_reply(stream: &mut TcpStream, reply: &Message) -> std::io::Result<()> {
    let bytes = bincode::serialize(reply).map_err(std::io::Error::other)?;
    let length = u32::try_from(bytes.len()).map_err(std::io::Error::other)?;
    stream.write_all(&length.to_be_bytes()).await?;
    stream.write_all(&bytes).await
}
