# syntax=docker/dockerfile:1.4.0
FROM rust:1.98.1-slim-bookworm AS builder

RUN set -x \
 && apt update \
 && apt install -y \
      clang \
      cmake \
      libudev-dev \
      make \
      libssl-dev \
      pkg-config \
      protobuf-compiler \
      zlib1g-dev \
 && rustc --version \
 && cargo --version

ENV PROTOC=/usr/bin/protoc
ENV PROTOC_INCLUDE=/usr/include
WORKDIR /app
COPY . .

ARG debug=false

RUN --mount=type=cache,mode=0777,target=/app/target \
    --mount=type=cache,mode=0777,target=/usr/local/cargo/registry \
    --mount=type=cache,mode=0777,target=/usr/local/cargo/git \
    if [ "$debug" = "false" ] ; then \
        cargo build --release --bin haqq-partner-relayer-agave; \
    else \
        RUSTFLAGS='-g -C force-frame-pointers=yes' cargo build --release --bin haqq-partner-relayer-agave; \
    fi \
 && cp target/release/haqq-partner-relayer-agave ./

FROM debian:bookworm-slim AS haqq-partner-relayer-agave
RUN apt-get -qq update && apt-get -qq -y install ca-certificates libssl3 && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY --from=builder /app/haqq-partner-relayer-agave ./
ENTRYPOINT ["./haqq-partner-relayer-agave"]
