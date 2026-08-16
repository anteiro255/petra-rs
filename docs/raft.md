# Raft replication

Petra can replicate its data across a cluster of brokers using the [Raft
consensus algorithm](https://raft.github.io/). Raft is currently used for
**replication only**; sharding (splitting topics across nodes) is planned for a
later release.

## Enabling Raft

Raft is disabled by default. To enable it, set `PETRA_RAFT_ENABLED=1` and
provide the cluster membership:

- `PETRA_RAFT_NODE_ID` — this node's unique id (mandatory).
- `PETRA_RAFT_PEER_ADDRESSES` — the addresses of **all** nodes in the cluster,
  including this one, separated by commas.
- `PETRA_RAFT_PEER_NODE_IDS` — the node ids of **all** nodes in the cluster,
  including this one, separated by commas. The i-th id corresponds to the i-th
  address.

The node's own address (the one matching its `NODE_ID`) is used as the Raft RPC
listen address. The client-facing server continues to listen on
`PETRA_SERVER_ADDRESS`.

Example of a three-node cluster:

| Node | `PETRA_RAFT_NODE_ID` | `PETRA_RAFT_PEER_ADDRESSES`            | `PETRA_RAFT_PEER_NODE_IDS` |
| ---- | -------------------- | -------------------------------------- | -------------------------- |
| 1    | `1`                  | `10.0.0.1:9093,10.0.0.2:9093,10.0.0.3:9093` | `1,2,3`            |
| 2    | `2`                  | `10.0.0.1:9093,10.0.0.2:9093,10.0.0.3:9093` | `1,2,3`            |
| 3    | `3`                  | `10.0.0.1:9093,10.0.0.2:9093,10.0.0.3:9093` | `1,2,3`            |

## How writes and reads are handled

- **Writes** (`Put`, `CreateTopic`, `DeleteTopic`) are appended to the Raft
  replicated log, replicated to a majority of the cluster, and only then applied
  to local storage. The client is answered once the entry is committed and
  applied.
- **Reads** (`Get`, `GetTopicMeta`) are served directly from the local node's
  storage.

When a client sends a write to a node that is not the leader, the node replies
with the `NotLeader` error (protocol error code `8`). The client should retry
the request against the current leader.

## Persistence

The replicated log is stored as a single bincode file at
`$(PETRA_STORAGE_PATH)/raft/log`. It is loaded on startup so a node can resume
replication after a restart. The applied state lives in the normal topic storage
under `$(PETRA_STORAGE_PATH)/data/` and `$(PETRA_STORAGE_PATH)/metadata/`.

## Configuration reference

See [config.md](config.md) for the full list of `PETRA_RAFT_*` environment
variables.
