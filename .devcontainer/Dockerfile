# Match the toolchain in deploy/Dockerfile.
FROM rust:1.100.1-slim-bookworm@sha256:47145dcd375f5f2a29b245a79009b5a341c6001cf42e9bff5f5e5ab9f4abf16a

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        bash build-essential ca-certificates curl git pkg-config procps \
        python3 python3-yaml strace \
    && rm -rf /var/lib/apt/lists/*

COPY install-tools.sh /tmp/forge-install-tools.sh
RUN sh /tmp/forge-install-tools.sh /usr/local/bin \
    && rm /tmp/forge-install-tools.sh \
    && rustup component add clippy rustfmt

RUN useradd --create-home --uid 1000 --user-group --shell /bin/bash vscode

# Keep the base image's toolchain on PATH. Store registry caches under the
# workspace user's home so Cargo can write them without elevating privileges.
ENV CARGO_HOME=/home/vscode/.cargo
USER vscode
