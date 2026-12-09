FROM rust:1.100.0-slim-bookworm AS build

RUN apt-get update \
    && apt-get install --no-install-recommends -y cmake g++ make pkg-config \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock build.rs ./
COPY migrations ./migrations
COPY src ./src
COPY assets/orbigate-logo.png ./assets/orbigate-logo.png
RUN cargo build --locked --release --bin orbigate

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install --no-install-recommends -y ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && install -d -o 10001 -g 10001 -m 0700 /var/lib/orbigate
COPY --from=build /src/target/release/orbigate /usr/local/bin/orbigate
USER 10001:10001
ENTRYPOINT ["/usr/local/bin/orbigate"]
