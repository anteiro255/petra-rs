# Small tasks

- [ ] Add time parsing to cli

# Middle tasks/features

- [x] Add returning errors in responses
- [x] Add support of creating topics from a client
- [x] Add a cli for communicating with the database and viewing binary messages as text and as JSON

# Huge features

- [ ] Add Raft support

# Very complex

- [ ] switch from tokio to tokio_uring
- [ ] Add zero-copy support(copy from network right to disk bypassing RAM via tokio_uring and nix::fcntl::splice)
