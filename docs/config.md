The message broker can be configured via environment virables. All the variables have the `PETRA_` prefix

### Remarks

Timeouts and durations are specified via time measure postfixes: 1ms, 2s, 3m, 4h

The "_**Default**_" column means the value that will be used if the var is not specified

### Server configuration

All the server related variables have prefix `SERVER_`, that is, `PETRA_SERVER_` overall

| Env var(without prefixes) | Default        | Description                                                                                      |
| ------------------------- | -------------- | ------------------------------------------------------------------------------------------------ |
| `ADDRESS`                 | `0.0.0.0:9092` | The address the server will be run at                                                            |
| `IDLE_TIMEOUT`            | `off`          | Time that the server waits for new letters                                                       |
| `READ_TIMEOUT`            | `5s`           | Timeout that starts after reading the first byte of a latter and lates to reading all the letter |

### Storage configuration

All the storage related variables have prefix `STORAGE_`, that is, `PETRA_STORAGE_` overall

| Env var(without prefixes) | Default           | Description                                       |
| ------------------------- | ----------------- | ------------------------------------------------- |
| `PATH`                    | `/var/lib/petra/` | directory in which all the databse will be stored |

### Raft configuration

All the raft related variables have prefix `RAFT_`, that is, `PETRA_RAFT_` overall

| Env var(without prefixes) | Default                                            | Description                                                                                                             |
| ------------------------- | -------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------- |
| `ENABLED`                 | `0`                                                | whether raft replication is enabled (`0` or `1`)                                                                        |
| `NODE_ID`                 | ——, mandatory to specify if `PETRA_RAFT_ENABLED=1` | unique id of this node in the raft cluster                                                                              |
| `PEER_ADDRESSES`          | ——                                                 | addresses of all the nodes of the raft cluster (including this one), separated with commas                              |
| `PEER_NODE_IDS`           | ——                                                 | node ids of all the nodes of the raft cluster (including this one), separated with commas, paired with `PEER_ADDRESSES` |
| `TOPIC_REPLICATIONS`      | `1`                                                | quantity of copies of the same topic in the cluster on different nodes (reserved for future sharding)                   |

### Log configuration

All the storage related variables have prefix `LOG_`, that is, `PETRA_LOG_` overall

| Env var(without prefixes) | Default | Description                                                                                                                                       | Possible values                         |
| ------------------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------- |
| `LEVEL`                   | `info`  | level of logs, default value `info` means shows all the logs that are the level `info` or more important, that is, `info`, `warn`, `error`, `off` | "debug", "info", "warn", "error", "off" |
