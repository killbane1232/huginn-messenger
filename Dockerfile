FROM rust:1.100-bookworm AS builder
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates crates
COPY tests tests
RUN cargo build --locked --release -p huginn-cli

FROM debian:bookworm-slim
COPY --from=builder /src/target/release/huginn-cli /usr/local/bin/huginn-cli
RUN mkdir /data && chown 65532:65532 /data
WORKDIR /data
USER 65532:65532
ENTRYPOINT ["huginn-cli"]
CMD ["--stdio"]
