# Build image
FROM rust:1-bookworm AS builder

RUN rustup target add x86_64-unknown-linux-musl

WORKDIR /build

COPY ./Cargo.toml ./Cargo.lock ./
COPY ./src ./src

RUN cargo build --release --locked --target x86_64-unknown-linux-musl

# Run image
FROM alpine:3.20 AS runtime

RUN apk add --no-cache ca-certificates \
    && addgroup -S petra \
    && adduser -S -G petra -h /var/lib/petra -s /sbin/nologin petra \
    && mkdir -p /var/lib/petra \
    && chown -R petra:petra /var/lib/petra

COPY --from=builder /build/target/x86_64-unknown-linux-musl/release/petra-rs /usr/local/bin/petra-rs

USER petra

EXPOSE 9092

ENV PETRA_STORAGE_PATH=/var/lib/petra
VOLUME ["/var/lib/petra"]

ENTRYPOINT ["/usr/local/bin/petra-rs"]
