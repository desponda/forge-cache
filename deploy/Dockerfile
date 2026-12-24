FROM rust:1.100.1-slim-bookworm@sha256:47145dcd375f5f2a29b245a79009b5a341c6001cf42e9bff5f5e5ab9f4abf16a AS build
WORKDIR /build
COPY native/ native/
COPY proto/ proto/
# Optional build-only CA bundle for environments with TLS inspection.
RUN --mount=type=secret,id=cargo_ca \
    if [ -f /run/secrets/cargo_ca ]; then export CARGO_HTTP_CAINFO=/run/secrets/cargo_ca; fi; \
    cargo build --manifest-path native/service/Cargo.toml --release --locked --bin forge-service \
    && install -m 0555 native/service/target/release/forge-service /forge-service

FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c
RUN install -d -o 1000 -g 1000 -m 0700 /data
COPY --from=build /forge-service /usr/local/bin/forge-service
USER 1000:1000
CMD ["forge-service", "/data", "9092"]
