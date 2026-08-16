# Small tasks

# Middle tasks/features

- [x] Add support of creating topics from a client
- [ ] Add a cli for communicating with the database and viewing binary messages as text and as JSON

# Huge features

- [x] switch from tokio to tokio_uring
- [ ] Add zero-copy support(copy from network right to disk bypassing RAM via tokio_uring and nix::fcntl::splice)
- [ ] Add Raft support
