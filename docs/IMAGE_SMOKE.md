# Local service image smoke check

This check exercises the Rust service container without contacting external services. It requires Docker and a locally built image from the checkout being reviewed. Build the image only when the pinned Rust base and locked Cargo dependencies are already available locally; the smoke runner itself never builds or pulls an image.

The image must use the runtime command from `deploy/Dockerfile`. If the pinned Rust base and Cargo dependencies are already cached, build without network access:

```sh
docker build --pull=false --network=none --file deploy/Dockerfile --tag forge-cache-image-smoke:local .
```

The runner inspects the local image, then refers to its immutable image ID with `--pull=never`. It creates a uniquely named disposable container and volume, runs the container read-only with no network interface, and checks Docker’s `HostConfig.ReadonlyRootfs` and `HostConfig.NetworkMode` values. It removes the container by immutable ID. Before removing the volume, it rechecks the random ownership label and skips cleanup if the label no longer matches.

## Commands

Run the offline checks on any host:

```sh
python3 scripts/check-service-image.py --self-test
```

On a host with Docker and the locally built image, run:

```sh
python3 scripts/check-service-image.py forge-cache-image-smoke:local
```

The runtime check bounds Docker CLI operations, waits for the service’s loopback readiness probe, checks that the configured service user is nonroot, and requires the root write probe to fail specifically with a read-only filesystem error. It writes a random marker to the disposable named volume, restarts the same container, checks readiness again and confirms the marker survived. Finally, it sends the configured stop signal with a 45 second timeout and requires exit status 0 before the timeout.

## What this proves

The marker verifies that the named Docker volume remains attached and retains bytes across a container restart. It is not an application-level CAS write or an independent check of the Rust store’s recovery semantics. The check runs with `--network=none`; `forge-service check` connects to the service’s own loopback listener. No host port is published.

An idle process exiting with status 0 verifies the service’s handled stop path. It does not prove that active RPCs drain correctly or that an interrupted store mutation is recovered safely. Those need separate RPC and crash tests. Keep image ID, command, OS and Docker version with the Linux VM result. Do not treat this smoke check as production qualification.

If the image is missing, Docker is unavailable, its configured command differs from `deploy/Dockerfile`, startup fails, the root filesystem accepts a root write, persistence fails, or shutdown exceeds the timeout or exits nonzero, the command fails. Cleanup removes only the generated container and volume names; it does not prune images or other Docker resources.
