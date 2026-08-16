use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use rand::Rng;
use tokio::net::TcpListener;
use tokio::sync::{RwLock, mpsc};
use tokio::time::{Instant, sleep};

use crate::app::config::RaftConfig;
use crate::app::server::protocol::{Request, Response, ResponseError};
use crate::app::storage::Storage;

use self::log::{Log, LogEntry};
use self::peer::{Peers, ReplySender};
use self::rpc::{
    AppendEntriesRequest, AppendEntriesResponse, Message, RequestVoteRequest, RequestVoteResponse,
};

pub mod log;
pub mod peer;
pub mod rpc;

/// The minimum election timeout. The actual timeout is randomized in
/// `[ELECTION_TIMEOUT_MIN, ELECTION_TIMEOUT_MAX)` to avoid split votes. It must
/// be much larger than the heartbeat interval so a freshly elected leader has
/// time to send heartbeats that reset its followers' timers before they fire
/// again.
const ELECTION_TIMEOUT_MIN: Duration = Duration::from_millis(1500);
const ELECTION_TIMEOUT_MAX: Duration = Duration::from_millis(3000);
/// How often a leader sends heartbeats (empty AppendEntries).
const HEARTBEAT_INTERVAL: Duration = Duration::from_millis(150);

/// The role of a Raft node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Role {
    Follower,
    Candidate,
    Leader,
}

/// A command sent to the Raft actor by the rest of the broker.
///
/// Requests are carried as their serialized bytes so the command channel can be
/// `'static` without leaking borrowed data.
pub enum Command {
    /// A client write request to be replicated and applied.
    Propose {
        data: Vec<u8>,
        reply: mpsc::UnboundedSender<Response>,
    },
    /// A client read request to be served from local storage.
    Read {
        data: Vec<u8>,
        reply: mpsc::UnboundedSender<Response>,
    },
    /// The reply to an RPC we sent to a peer.
    RpcReply { peer_id: u64, message: Message },
}

/// The Raft consensus module.
///
/// A single task owns all mutable consensus state (term, vote, log, commit
/// index, role, and the per-peer replication state). The rest of the broker
/// talks to it through a command channel, which serializes all mutations and
/// makes the module safe to share across many client connections.
pub struct Raft {
    config: RaftConfig,
    storage: Arc<Storage>,
    command_tx: mpsc::UnboundedSender<Command>,
    /// The current leader's node id, if known. Read by clients to redirect
    /// write requests.
    leader: Arc<RwLock<Option<u64>>>,
}

impl Raft {
    /// Creates the Raft module and spawns the actor task. If Raft is disabled
    /// in the config, the returned handle is inert: `exec` applies directly to
    /// local storage and `leader()` always returns `None`.
    pub async fn new(config: RaftConfig, storage: Arc<Storage>) -> std::io::Result<Self> {
        let (command_tx, command_rx) = mpsc::unbounded_channel();
        let raft = Self {
            config: config.clone(),
            storage: Arc::clone(&storage),
            command_tx: command_tx.clone(),
            leader: Arc::new(RwLock::new(None)),
        };

        if config.enabled {
            let actor = Actor::new(
                config,
                Arc::clone(&storage),
                Arc::clone(&raft.leader),
                command_tx,
            );
            tokio::spawn(actor.run(command_rx));
        }

        Ok(raft)
    }

    /// Whether Raft replication is enabled.
    pub fn enabled(&self) -> bool {
        self.config.enabled
    }

    /// The node id of this broker, if Raft is enabled.
    pub fn node_id(&self) -> Option<u64> {
        self.config.node_id
    }

    /// The current leader's node id, if known.
    pub async fn leader(&self) -> Option<u64> {
        *self.leader.read().await
    }

    /// Executes a client request.
    ///
    /// If Raft is disabled, the request is applied directly to local storage.
    /// Otherwise, write requests are replicated through the consensus log
    /// before being applied, and read requests are served from local storage.
    pub async fn exec(&self, request: &Request<'_>) -> Response {
        if !self.config.enabled {
            return self.storage.exec_req(request).await;
        }
        let data = match Vec::<u8>::try_from(request) {
            Ok(data) => data,
            Err(_) => return Err(ResponseError::WrongInput),
        };
        match request {
            Request::Get { .. } | Request::GetTopicMeta { .. } => self.read(data).await,
            _ => self.propose(data).await,
        }
    }

    /// Proposes a write request to the Raft log and waits for it to be
    /// committed and applied.
    async fn propose(&self, data: Vec<u8>) -> Response {
        let (reply_tx, mut reply_rx) = mpsc::unbounded_channel();
        if self
            .command_tx
            .send(Command::Propose {
                data,
                reply: reply_tx,
            })
            .is_err()
        {
            return Err(ResponseError::Internal);
        }
        reply_rx
            .recv()
            .await
            .unwrap_or(Err(ResponseError::Internal))
    }

    /// Serves a read request from local storage.
    async fn read(&self, data: Vec<u8>) -> Response {
        let (reply_tx, mut reply_rx) = mpsc::unbounded_channel();
        if self
            .command_tx
            .send(Command::Read {
                data,
                reply: reply_tx,
            })
            .is_err()
        {
            return Err(ResponseError::Internal);
        }
        reply_rx
            .recv()
            .await
            .unwrap_or(Err(ResponseError::Internal))
    }
}

/// The mutable state owned by the Raft actor task.
struct Actor {
    node_id: u64,
    storage: Arc<Storage>,
    leader: Arc<RwLock<Option<u64>>>,
    peers: Peers,
    /// The channel used to deliver RPC replies back to the actor's select loop.
    command_tx: mpsc::UnboundedSender<Command>,
    /// The address the Raft RPC server listens on: the node's own address from
    /// the peer list.
    listen_address: SocketAddr,

    role: Role,
    current_term: u64,
    voted_for: Option<u64>,
    log: Log,
    commit_index: u64,
    /// The index of the highest entry applied to local storage.
    last_applied: u64,

    /// Per-peer replication state, used only by the leader.
    next_index: HashMap<u64, u64>,
    match_index: HashMap<u64, u64>,
    /// The deadline at which a leader sends its next heartbeat. Set to a far
    /// future instant when the node is not the leader, so the select loop never
    /// fires it.
    leader_deadline: Instant,
    /// The deadline at which a follower/candidate will start an election.
    election_deadline: Instant,

    /// Proposals waiting to be applied, keyed by log index.
    pending: HashMap<u64, mpsc::UnboundedSender<Response>>,

    votes_received: u64,
    /// The number of votes needed to win an election or commit an entry.
    quorum: u64,
}

impl Actor {
    fn new(
        config: RaftConfig,
        storage: Arc<Storage>,
        leader: Arc<RwLock<Option<u64>>>,
        command_tx: mpsc::UnboundedSender<Command>,
    ) -> Self {
        let node_id = config.node_id.unwrap();
        let mut peers = Peers::new();
        let mut listen_address = config.server_address;
        for (id, address) in config
            .peer_node_ids
            .iter()
            .zip(config.peer_addresses.iter())
        {
            if *id == node_id {
                listen_address = *address;
            } else {
                peers.add(*id, *address);
            }
        }
        let peer_count = peers.len() as u64;
        let quorum = peer_count.div_ceil(2) + 1;

        Actor {
            node_id,
            storage,
            leader,
            peers,
            command_tx,
            listen_address,
            role: Role::Follower,
            current_term: 0,
            voted_for: None,
            log: Log::new(),
            commit_index: 0,
            last_applied: 0,
            next_index: HashMap::new(),
            match_index: HashMap::new(),
            leader_deadline: Instant::now() + Duration::from_secs(3600),
            election_deadline: Instant::now() + random_election_timeout(),
            pending: HashMap::new(),
            votes_received: 0,
            quorum,
        }
    }

    async fn run(mut self, mut command_rx: mpsc::UnboundedReceiver<Command>) {
        let log_path = self.log_path();
        match log::load(&log_path).await {
            Ok(log) => self.log = log,
            Err(error) => {
                tracing::error!(%error, "failed to load raft log; starting with an empty log");
            }
        }

        // Start the Raft RPC server.
        let listener = match TcpListener::bind(self.listen_address).await {
            Ok(listener) => listener,
            Err(error) => {
                tracing::error!(%error, address = %self.listen_address, "failed to bind raft RPC server");
                return;
            }
        };
        tracing::info!(address = %self.listen_address, "raft RPC server started");

        let mut rpc_rx = {
            let (tx, rx) = mpsc::unbounded_channel();
            tokio::spawn(accept_loop(listener, tx));
            rx
        };

        loop {
            tokio::select! {
                command = command_rx.recv() => {
                    match command {
                        Some(command) => self.handle_command(command).await,
                        None => break,
                    }
                }
                rpc = rpc_rx.recv() => {
                    if let Some((message, reply)) = rpc {
                        self.handle_rpc(message, reply).await;
                    }
                }
                _ = sleep_until(self.election_deadline) => {
                    self.on_election_timeout().await;
                }
                _ = sleep_until(self.leader_deadline) => {
                    self.on_leader_tick().await;
                }
            }
        }
    }

    fn log_path(&self) -> PathBuf {
        self.storage.config().path.join("raft").join("log")
    }

    async fn handle_command(&mut self, command: Command) {
        match command {
            Command::Propose { data, reply } => self.propose(data, reply).await,
            Command::Read { data, reply } => {
                let response = match Request::try_from(data.as_slice()) {
                    Ok(request) => self.storage.exec_req(&request).await,
                    Err(_) => Err(ResponseError::WrongInput),
                };
                let _ = reply.send(response);
            }
            Command::RpcReply { peer_id, message } => self.handle_rpc_reply(peer_id, message).await,
        }
    }

    /// Handles an RPC received from a peer.
    async fn handle_rpc(&mut self, message: Message, reply: ReplySender) {
        match message {
            Message::AppendEntries(request) => {
                let response = self.handle_append_entries(&request).await;
                let _ = reply.send(Message::AppendEntriesResponse(response));
            }
            Message::RequestVote(request) => {
                let response = self.handle_request_vote(&request).await;
                let _ = reply.send(Message::RequestVoteResponse(response));
            }
            // Responses are consumed by the sender's outbound task, so these
            // variants should never arrive through the RPC channel.
            Message::AppendEntriesResponse(_) | Message::RequestVoteResponse(_) => {}
        }
    }

    /// Handles the reply to an RPC we sent to a peer.
    async fn handle_rpc_reply(&mut self, peer_id: u64, message: Message) {
        match message {
            Message::AppendEntriesResponse(response) => {
                self.handle_append_entries_response(peer_id, response).await;
            }
            Message::RequestVoteResponse(response) => {
                self.handle_request_vote_response(response).await;
            }
            // We never receive these as replies.
            Message::AppendEntries(_) | Message::RequestVote(_) => {}
        }
    }

    /// The AppendEntries handler (follower/candidate side).
    async fn handle_append_entries(
        &mut self,
        request: &AppendEntriesRequest,
    ) -> AppendEntriesResponse {
        if request.term < self.current_term {
            return AppendEntriesResponse {
                term: self.current_term,
                success: false,
                last_index: self.log.last_index(),
            };
        }
        if request.term > self.current_term {
            self.become_follower(request.term).await;
        }
        // A valid leader resets our election timer.
        self.election_deadline = Instant::now() + random_election_timeout();
        *self.leader.write().await = Some(request.leader_id);

        // Reject if the log does not contain an entry at prev_log_index with
        // term prev_log_term.
        if self.log.term_at(request.prev_log_index) != request.prev_log_term {
            return AppendEntriesResponse {
                term: self.current_term,
                success: false,
                last_index: self.log.last_index(),
            };
        }

        // Append any new entries, truncating conflicting ones.
        for (i, entry) in request.entries.iter().enumerate() {
            let index = request.prev_log_index + 1 + i as u64;
            if self.log.term_at(index) != entry.term {
                self.log.truncate(index - 1);
                self.log.push(entry.clone());
            }
        }

        // Update commit index.
        if request.leader_commit > self.commit_index {
            self.commit_index = request.leader_commit.min(self.log.last_index());
            self.apply_committed().await;
        }

        AppendEntriesResponse {
            term: self.current_term,
            success: true,
            last_index: self.log.last_index(),
        }
    }

    /// The RequestVote handler (follower/candidate side).
    async fn handle_request_vote(&mut self, request: &RequestVoteRequest) -> RequestVoteResponse {
        if request.term < self.current_term {
            return RequestVoteResponse {
                term: self.current_term,
                vote_granted: false,
            };
        }
        if request.term > self.current_term {
            self.become_follower(request.term).await;
        }
        let log_ok = request.last_log_term > self.log.last_term()
            || (request.last_log_term == self.log.last_term()
                && request.last_log_index >= self.log.last_index());
        let can_vote = self.voted_for.is_none() || self.voted_for == Some(request.candidate_id);
        if log_ok && can_vote {
            self.voted_for = Some(request.candidate_id);
            self.election_deadline = Instant::now() + random_election_timeout();
            RequestVoteResponse {
                term: self.current_term,
                vote_granted: true,
            }
        } else {
            RequestVoteResponse {
                term: self.current_term,
                vote_granted: false,
            }
        }
    }

    /// The AppendEntries response handler (leader side).
    async fn handle_append_entries_response(
        &mut self,
        peer_id: u64,
        response: AppendEntriesResponse,
    ) {
        if self.role != Role::Leader {
            return;
        }
        if response.term > self.current_term {
            self.become_follower(response.term).await;
            return;
        }
        if response.success {
            // The follower reports the last index it now holds, which is the
            // highest index it has matched.
            let matched = response.last_index;
            self.next_index.insert(peer_id, matched + 1);
            self.match_index.insert(peer_id, matched);
        } else {
            let backoff = self
                .next_index
                .get(&peer_id)
                .copied()
                .unwrap_or(1)
                .saturating_sub(1);
            self.next_index.insert(peer_id, backoff.max(1));
        }
        self.advance_commit().await;
    }

    /// The RequestVote response handler (candidate side).
    async fn handle_request_vote_response(&mut self, response: RequestVoteResponse) {
        if self.role != Role::Candidate {
            return;
        }
        if response.term > self.current_term {
            self.become_follower(response.term).await;
            return;
        }
        if response.vote_granted {
            self.votes_received += 1;
            if self.votes_received >= self.quorum {
                self.become_leader().await;
            }
        }
    }

    /// Called when the election timeout elapses: a follower or candidate starts
    /// a new election.
    async fn on_election_timeout(&mut self) {
        if self.role != Role::Leader {
            self.start_election().await;
        }
    }

    /// Called when the leader's heartbeat deadline elapses: send heartbeats.
    async fn on_leader_tick(&mut self) {
        if self.role == Role::Leader {
            self.leader_deadline = Instant::now() + HEARTBEAT_INTERVAL;
            self.send_heartbeat().await;
        }
    }

    /// Starts a new election: increments the term, votes for itself, and asks
    /// peers for their votes.
    async fn start_election(&mut self) {
        self.current_term += 1;
        self.role = Role::Candidate;
        self.voted_for = Some(self.node_id);
        self.votes_received = 1;
        self.election_deadline = Instant::now() + random_election_timeout();

        let request = RequestVoteRequest {
            term: self.current_term,
            candidate_id: self.node_id,
            last_log_index: self.log.last_index(),
            last_log_term: self.log.last_term(),
        };
        self.peers
            .broadcast(Message::RequestVote(request), self.command_tx.clone());
    }

    /// Becomes the leader of the current term.
    async fn become_leader(&mut self) {
        self.role = Role::Leader;
        *self.leader.write().await = Some(self.node_id);
        self.leader_deadline = Instant::now() + HEARTBEAT_INTERVAL;
        // Initialize next_index and match_index for every peer.
        let last_index = self.log.last_index();
        for peer_id in self.peers.peer_ids() {
            self.next_index.insert(peer_id, last_index + 1);
            self.match_index.insert(peer_id, 0);
        }
        tracing::info!(term = self.current_term, "became the raft leader");
        self.send_heartbeat().await;
    }

    /// Sends AppendEntries (possibly with new entries) to all peers.
    async fn send_heartbeat(&mut self) {
        if self.role != Role::Leader {
            return;
        }
        for peer_id in self.peers.peer_ids() {
            let next = *self
                .next_index
                .get(&peer_id)
                .unwrap_or(&(self.log.last_index() + 1));
            let prev_log_index = next.saturating_sub(1);
            let prev_log_term = self.log.term_at(prev_log_index);
            let entries = self.log.from(next).to_vec();
            let request = AppendEntriesRequest {
                term: self.current_term,
                leader_id: self.node_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit: self.commit_index,
            };
            self.peers.send(
                peer_id,
                Message::AppendEntries(request),
                self.command_tx.clone(),
            );
        }
    }

    /// Advances the commit index if a majority of the cluster has replicated
    /// the entry at the candidate index, then applies newly committed entries.
    async fn advance_commit(&mut self) {
        if self.role != Role::Leader {
            return;
        }
        let mut index = self.commit_index + 1;
        while index <= self.log.last_index() {
            let replicated = self
                .match_index
                .values()
                .filter(|&&matched| matched >= index)
                .count() as u64
                + 1; // +1 for the leader itself
            if replicated >= self.quorum && self.log.term_at(index) == self.current_term {
                self.commit_index = index;
                index += 1;
            } else {
                break;
            }
        }
        self.apply_committed().await;
    }

    /// Applies all committed-but-unapplied entries to local storage and replies
    /// to the waiting proposals.
    async fn apply_committed(&mut self) {
        while self.last_applied < self.commit_index {
            self.last_applied += 1;
            let entry = match self.log.get(self.last_applied) {
                Some(entry) => entry,
                None => break,
            };
            let request = match Request::try_from(entry.data.as_slice()) {
                Ok(request) => request,
                Err(error) => {
                    tracing::error!(%error, index = self.last_applied, "failed to parse raft log entry");
                    continue;
                }
            };
            let response = self.storage.exec_req(&request).await;
            if let Some(reply) = self.pending.remove(&self.last_applied) {
                let _ = reply.send(response.clone());
            }
            if let Err(error) = response {
                tracing::error!(%error, index = self.last_applied, "failed to apply raft log entry");
            }
        }
        if let Err(error) = log::save(&self.log, &self.log_path()).await {
            tracing::error!(%error, "failed to persist raft log");
        }
    }

    /// Proposes a write request: appends it to the log and replicates it.
    async fn propose(&mut self, data: Vec<u8>, reply: mpsc::UnboundedSender<Response>) {
        if self.role != Role::Leader {
            let _ = reply.send(Err(ResponseError::NotLeader));
            return;
        }
        let index = self.log.last_index() + 1;
        self.log.push(LogEntry {
            term: self.current_term,
            data,
        });
        self.pending.insert(index, reply);
        self.send_heartbeat().await;
    }

    /// Transitions to follower for the given term.
    async fn become_follower(&mut self, term: u64) {
        // A leader that steps down must answer its in-flight proposals so the
        // waiting clients do not hang. The entries may still be committed by the
        // new leader, but we can no longer guarantee their outcome.
        for (_, reply) in self.pending.drain() {
            let _ = reply.send(Err(ResponseError::NotLeader));
        }
        self.role = Role::Follower;
        self.current_term = term;
        self.voted_for = None;
        *self.leader.write().await = None;
        self.leader_deadline = Instant::now() + Duration::from_secs(3600);
        self.election_deadline = Instant::now() + random_election_timeout();
    }
}

/// Accepts incoming Raft RPC connections. Each connection is served by its own
/// task that reads a request, forwards it to the actor, and writes the reply
/// back — a strict request/response loop per connection.
async fn accept_loop(listener: TcpListener, tx: mpsc::UnboundedSender<(Message, ReplySender)>) {
    loop {
        let (stream, addr) = match listener.accept().await {
            Ok(connection) => connection,
            Err(error) => {
                tracing::error!(%error, "raft RPC accept failed");
                continue;
            }
        };
        let tx = tx.clone();
        tokio::spawn(async move {
            let mut stream = stream;
            loop {
                match peer::read_rpc(&mut stream).await {
                    Ok((message, (sender, mut receiver))) => {
                        if tx.send((message, sender)).is_err() {
                            break;
                        }
                        // Wait for the actor to produce the reply (its handler
                        // always sends exactly one) and write it back.
                        match receiver.recv().await {
                            Some(reply) => {
                                if peer::write_reply(&mut stream, &reply).await.is_err() {
                                    break;
                                }
                            }
                            None => break,
                        }
                    }
                    Err(error) => {
                        tracing::debug!(%error, address = %addr, "raft RPC connection closed");
                        break;
                    }
                }
            }
        });
    }
}

/// A random election timeout in `[ELECTION_TIMEOUT_MIN, ELECTION_TIMEOUT_MAX)`.
fn random_election_timeout() -> Duration {
    let min = ELECTION_TIMEOUT_MIN.as_millis() as u64;
    let max = ELECTION_TIMEOUT_MAX.as_millis() as u64;
    Duration::from_millis(rand::thread_rng().gen_range(min..max))
}

async fn sleep_until(deadline: Instant) {
    sleep(deadline.saturating_duration_since(Instant::now())).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::config::StorageConfig;
    use crate::app::server::protocol::{Request, ResponseOK};
    use crate::app::storage::Storage;

    /// Builds a Raft node with the given id. The cluster is fixed at three
    /// nodes listening on ports 19091..19093; each node's own address matches
    /// its id.
    async fn node(id: u64, storage_path: &std::path::Path) -> Raft {
        let peer_addresses: Vec<SocketAddr> = (19091..=19093)
            .map(|port| format!("127.0.0.1:{port}").parse().unwrap())
            .collect();
        let config = RaftConfig {
            enabled: true,
            node_id: Some(id),
            peer_addresses,
            peer_node_ids: vec![1, 2, 3],
            topic_replications: 1,
            server_address: "127.0.0.1:19090".parse().unwrap(),
        };
        let storage = Arc::new(
            Storage::new(StorageConfig {
                path: storage_path.to_path_buf(),
            })
            .await
            .unwrap(),
        );
        Raft::new(config, storage).await.unwrap()
    }

    /// Waits until some node reports itself as the leader and returns its index
    /// in `nodes`. A node reports itself as leader only after it actually won
    /// the election, so writes can be sent to it directly.
    async fn wait_for_leader(nodes: &[Raft], timeout: Duration) -> Option<usize> {
        let deadline = Instant::now() + timeout;
        loop {
            for (index, raft) in nodes.iter().enumerate() {
                if raft.leader().await == Some(index as u64 + 1) {
                    return Some(index);
                }
            }
            if Instant::now() >= deadline {
                return None;
            }
            sleep(Duration::from_millis(50)).await;
        }
    }

    #[tokio::test]
    async fn elects_leader_and_replicates_writes() {
        let base = std::env::temp_dir().join(format!("petra-raft-{}", std::process::id()));
        let paths: Vec<_> = (1..=3).map(|i| base.join(format!("node{i}"))).collect();
        for path in &paths {
            let _ = tokio::fs::remove_dir_all(path).await;
        }

        let nodes = vec![
            node(1, &paths[0]).await,
            node(2, &paths[1]).await,
            node(3, &paths[2]).await,
        ];

        // Wait for any node to become leader and target writes at it.
        let leader_index = wait_for_leader(&nodes, Duration::from_secs(10))
            .await
            .expect("a leader should be elected");
        let leader_raft = &nodes[leader_index];
        let leader_id = leader_raft.leader().await.unwrap();

        // Create a topic and put a message through the leader.
        let create = Request::CreateTopic {
            topic_name: "events",
            segment_max_size: 1024,
            max_size: 4096,
            retention_message_time: 3600,
        };
        match leader_raft.exec(&create).await {
            Ok(_) => {}
            Err(error) => {
                eprintln!("create failed: {error:?}");
                panic!("create command failed");
            }
        }
        let put = Request::Put {
            topic_name: "events",
            message: b"hello",
        };
        assert!(leader_raft.exec(&put).await.is_ok());

        // The write must be replicated to every follower. Reads are served from
        // local storage, so a Get on any node should return the message once
        // the entry has been applied there.
        let get = Request::Get {
            topic_name: "events",
            offset: 0,
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let mut all_replicated = true;
            for raft in &nodes {
                match raft.exec(&get).await {
                    Ok(ResponseOK::Get(message)) if message == b"hello" => {}
                    _ => all_replicated = false,
                }
            }
            if all_replicated {
                break;
            }
            if Instant::now() >= deadline {
                panic!("message was not replicated to all nodes");
            }
            sleep(Duration::from_millis(100)).await;
        }

        tracing::info!(leader = leader_id, "cluster replicated the write");

        // A write to a follower must be rejected with NotLeader.
        let follower = &nodes[(leader_index + 1) % nodes.len()];
        let put_follower = Request::Put {
            topic_name: "events",
            message: b"nope",
        };
        assert!(matches!(
            follower.exec(&put_follower).await,
            Err(ResponseError::NotLeader)
        ));

        for path in &paths {
            let _ = tokio::fs::remove_dir_all(path).await;
        }
    }
}
