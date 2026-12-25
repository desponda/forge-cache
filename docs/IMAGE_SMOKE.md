# Local service image smoke check

The `service-image` example exercises a locally built service image using
Docker on a Unix host. Use an image built from the checkout under review.
The example resolves the active Docker context to an absolute Unix socket
and uses that socket for the trial and cleanup.

## Commands

Run from the repository root with locked Cargo dependencies cached. The
mocked Docker sequence can run without a daemon or an image.

```sh
cargo test --offline --locked --manifest-path native/Cargo.toml \
  --no-default-features --example service-image
cargo run --offline --locked --manifest-path native/Cargo.toml \
  --no-default-features --example service-image -- --self-test
```

The mocks exercise the successful lifecycle, command and image identity
checks, missing images, timeouts, unexpected root write failures, a wrong
volume, marker loss, nonzero or OOM shutdown, and cleanup ownership failures.
Run the live check separately with the cached image. A local build needs the
pinned builder and runtime base images and the locked Cargo inputs already
available to the builder.

```sh
docker build --pull=false --network=none --file deploy/Dockerfile --tag forge-cache-image-smoke:local .
cargo run --offline --locked --manifest-path native/Cargo.toml \
  --no-default-features --example service-image -- forge-cache-image-smoke:local
```

The smoke command accepts a local image tag or ID. It inspects the tag once
and creates its disposable container from the full immutable image ID with
`--pull=never`. Use `--startup-timeout SECONDS` for a positive finite
readiness budget after each start or restart, 20 seconds by default. Use
`--stop-timeout SECONDS` for the positive integer Docker grace period,
45 seconds by default. General Docker calls have a 30-second deadline and
each captured stream has a 1 MiB limit. The context lookup is capped at five
seconds and cleanup calls at ten seconds. Docker restart and stop commands
receive the configured stop budget plus five seconds for the CLI to return.
Invalid arguments return status 2. An unavailable Docker daemon, an
unsupported socket, a missing image, an unexpected runtime result, or a
deadline failure returns status 1 with a diagnostic.

## Runtime evidence

The image must declare a runtime user, use an empty entrypoint, and set
`forge-service /data 9092` as its command. The runner requires a nonroot
runtime UID, a read-only root filesystem, and `--network=none`. Docker
inspection must show exactly one writable mount at `/data`, with the
randomly labelled volume created for this trial. The root write probe must
fail with a read-only filesystem error. Readiness comes from
`forge-service check` against the container's own loopback listener.
The run publishes no host ports.

The runner writes a random marker to the named volume, restarts the same
container, checks readiness again, and reads the exact marker. The final
stop must return before the configured grace period. Docker must report a
stopped container with exit code 0 and no OOM kill.

Cleanup uses the verified immutable container ID. If creation loses its
reply, cleanup resolves the generated container name and checks its owner
label before removing the resolved ID. The volume label is checked again
before removal. Preserve any cleanup warning about an unverified or
relabeled resource. Such a resource is left in place. A failed command to
remove a verified resource fails the run. The harness issues no image
prune or publication commands.

Keep the image ID, exact command, OS, and Docker version with the Linux VM
result. A marker on a retained volume establishes that specific container
restart and volume check. Application-level CAS recovery and in-flight RPC
draining have separate [verification fixtures](VERIFICATION.md#native-shutdown).
Production rollout, external traffic, and multi-host recovery remain
separate [production gates](PRODUCTION.md).
