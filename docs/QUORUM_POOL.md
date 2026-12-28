# Two quorum routers on one loopback endpoint

To avoid downloading file outputs for action checks, enable the
[owner verifier](QUORUM.md#verify-files-without-downloading-them)
on every owner before starting the pool with `FORGE_LOCAL_VERIFY=1`.
The setting applies to both workers and any successors. Keep it off
when evaluating the default streamed path.

`quorum-pool CONFIG PORT` runs two independent Linux quorum routers on one
IPv4 loopback listener. Both workers accept connections from the same socket.
An HTTP/2 connection stays with the worker that accepted it. When a worker
dies, the other can accept new connections while the supervisor replaces its
sibling. RPCs on the dead worker can fail, including writes whose outcome is
uncertain. The supervisor never replays a mutation. Use the normal catalog
readback and immutable retry rules in [QUORUM.md](QUORUM.md).

## Require three payload copies

For a manual Linux loopback trial, start the three voters and three
standard owners in the [disposable cluster](QUORUM.md#start-a-disposable-cluster).
Use an empty catalog and a fresh `CONFIG` path. Enroll the owners, start
the pool on an unused port and check status from another shell.

```sh
FORGE=native/service/target/release/forge-service
FORGE_MIRROR_ACKS=3 "$FORGE" quorum-init "$CONFIG" 2379,2381,2383 19101,19102,19103
FORGE_MIRROR_ACKS=3 "$FORGE" quorum-pool "$CONFIG" 19000
# In another shell with the same FORGE and CONFIG paths
FORGE_MIRROR_ACKS=3 "$FORGE" quorum-status "$CONFIG"
```

Expect `acks` to be 3 and `repairs` to be 0. With a voter majority and
one owner offline, published blobs remain readable from a verified copy.
A new write to that triple needs all three acknowledgements. A disconnect
can leave bytes on both surviving owners while the client gets
`UNAVAILABLE`. Check the routed receipt before retrying the immutable upload
after recovery. Restore the same owner identity with strict reopen.
Shared member replacement requires a two-ack catalog.

The pool requires an explicit policy on every start. Three acknowledgements
are available only with the standard single-counter bootstrap. Shared
large, striped and guest pools still require two. Changing the setting
cannot convert an existing catalog. The installed service keeps its
two-ack policy. See the [owner loss check](VERIFICATION.md#standard-three-ack-pool).

## Start and observe

For the two-ack option, prepare pinned owner triples and three voters
as described in [two-copy catalog enrollment](QUORUM.md#enroll-a-two-copy-catalog).
Use a nonzero port distinct from every owner and voter port in the current
layout. Keep the original catalog bootstrap file available for the lifetime
of the supervisor. Each new worker rereads its bounded canonical bytes,
compares them with the supervisor's startup pin, then validates the catalog
and loads its current route before serving.

```sh
FORGE=native/service/target/release/forge-service
FORGE_MIRROR_ACKS=2 FORGE_FRONTEND_RAM_BYTES=67108864 \
  "$FORGE" quorum-pool "$CONFIG" 19000
```

Check catalog status from a separate shell while the pool runs.

```sh
FORGE=native/service/target/release/forge-service
FORGE_MIRROR_ACKS=2 "$FORGE" quorum-status "$CONFIG"
```

The supervisor writes exactly one readiness line to stdout, such as
`127.0.0.1:19000`, after both workers are ready. Send new clients to that
address. Worker slots and PIDs appear on stderr at readiness and after each
replacement. A worker's stderr is retained in a bounded tail for failures.

RAM is optional. Each worker has its own cache, so the configured byte
budget applies twice across the pool, plus each process's normal transport
and metadata costs. The standard RAM admission and coalescing settings apply
independently. Set `FORGE_INVENTORY_PORT=0` for one ephemeral loopback
`/metrics` endpoint per worker. Its address is included on the worker's
stderr readiness line. The address may change on restart, and counters
start at zero.
Leave the setting unset to disable metrics. A fixed inventory port and
other `FORGE_*` settings outside the pool's acknowledgement, RAM,
owner verification and inventory options fail startup, even when set to an empty or disabled value.
Scope these settings to the pool process. See the
[operator command inventory](MAINTENANCE_COMMANDS.md) and
[native settings](NATIVE_CONFIG.md#quorum-lab).

## Verify and stop

On an isolated cluster, save the two ready PIDs. Write and read a known
object through the shared endpoint, then kill one of those worker processes.
Use a new connection to verify exact bytes at the same endpoint and check
that the supervisor reports a new PID for the failed slot. Check any
interrupted write through the surviving router and its pinned owners. With
metrics enabled, use the new worker's reported address after replacement.
Run `quorum-health` and `quorum-status` separately to check owner identities
and the durable repair queue.

For exact payload and action checks, use the
[quorum probe](../native/service/examples/quorum-probe.rs) from the same
revision. On a fresh disposable catalog, run `quorum-probe seed 19000 812 1`
before the fault and `quorum-probe verify 19000 812 1` after losing one
worker. Record the surviving and replacement PIDs with those receipts.

The pool attempts four restarts per unstable worker slot, with delays of
250 ms, 500 ms, 1 s and 2 s. Each startup has a 30-second limit. A worker
that served for at least 30 seconds resets its slot's restart budget the
next time it exits. When the sibling exits, the supervisor checks the
replacement's readiness pipe before it acts. A valid waiting announcement
keeps the replacement serving and moves the restart to the newly failed
slot. If neither worker can establish readiness or the affected slot
exhausts its budget, the pool stops with an error.
SIGTERM and SIGINT to the supervisor drain
both workers. After 32 seconds it kills any still running and allows up to
two more seconds for reaping. Worker processes also exit if the supervisor
dies.

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --bin forge-service catalog::pool
```

This isolates router process loss on one Linux host. Host loss, a lost
catalog majority and owner failures remain governed by the underlying
quorum deployment. Qualify those failure domains and the intended client
retry behavior separately.
