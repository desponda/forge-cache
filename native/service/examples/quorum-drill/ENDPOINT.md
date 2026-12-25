# Controlled quorum endpoint switch

Run this drill in an isolated, disposable Linux guest or host with loopback,
mounted procfs, and a private writable `TMPDIR` with space for three voter
WALs and three owner stores. Supply trusted local etcd and etcdctl 3.7.5
executables. The controller creates its own strict three-copy catalog and
all listeners. It takes no existing catalog or owner directory as input.
Use a checkout containing the endpoint controller, probe mode and
`quorum-health` CLI. Build with the locked dependencies already cached.

```sh
CARGO_BUILD_JOBS=1 cargo build --offline --locked \
  --manifest-path native/service/Cargo.toml --bin forge-service \
  --example quorum-drill --example quorum-probe

target=native/service/target/debug
"$target/examples/quorum-drill" "$ETCD" "$ETCDCTL" \
  "$target/forge-service" "$target/examples/quorum-probe" --endpoint-failover
```

Set `ETCD` and `ETCDCTL` to executable paths. Adjust `target` if Cargo uses
a different target directory. Save stdout and stderr for the run along
with its exit status and the exact binary revisions. The endpoint option
includes the [cold recovery drill](README.md). Pass it as the sole
optional flag. The supervised child environments are cleared, so the
parent's acknowledgement policy cannot silently alter the fixture.

## Switch and verify

1. Start two routers against the same catalog. The controller verifies
   that each child owns its announced listener. It runs real
   `quorum-health` and seeds record 0 through router A.
2. Start a new ephemeral IPv4 loopback relay pointing at router A. The
   independent probe opens one gRPC channel to the relay and verifies
   record 0's blobs and action. Only then does it send the exact
   `ready\n` control frame.
3. The controller samples the relay counters, switches the destination
   for **new TCP connections** to router B, kills and reaps router A,
   checks router B's listener ownership again, and sends `go\n`.
   The relay keeps the same listener address. There is one switch and
   no switch back during the endpoint phase.
4. The same probe and channel verify the existing record, establish
   routed absence of the fresh record 1, then write and verify that
   record's blobs and action. After the endpoint phase, the controller
   starts a replacement router A from the same configuration and
   directly verifies both records there. The remaining outage and
   cold reopen checks use the router listeners directly. They do not
   route through the relay.

The relay handles up to eight simultaneous tunnels, including pending
connects, on one worker thread. It closes overflow sockets and uses two
4 KiB copy buffers per tunnel plus kernel socket buffers. Upstream
connects have a two-second budget, and relay startup and switch control
acknowledgements have five-second waits. An accepted socket retains its
chosen backend. The relay forwards TCP bytes and performs no gRPC parsing,
application buffering across connections, or request replay.

Only the post-switch read sequence for the pre-existing record can retry.
It starts byte verification again on the same channel after a recognized
transport failure. The retry classifier requires a compatible status with
a typed connection cause. A server-side refusal, integrity error or plain
status message does not qualify. Expect at most ten attempts with
100 ms between retryable failures, within the shared 15-second post-switch
window. Action checks and writes have no replay loop. A fresh write is
attempted only after absence is verified. The controller allows up to
65 seconds for the endpoint probe and 270 seconds for the enclosing cold
drill. On failure, retain the diagnostics and rerun only as a fresh
disposable drill.

## Evidence to retain

- The `quorum-endpoint` line has a `forge-endpoint-v1` client receipt
  with the actual relay port, `verified_before=1`, `verified_after=2`
  and `written_after=1`. It also records `read_retries` from 0 through 9
  and `recovery_us`, measured from receipt of `go` through verification
  of record 0's blobs and action. `switch_us` is the controller interval
  covering relay switch, primary stop and standby listener recheck through
  sending `go`. Neither field alone measures client downtime.
- The controller checks `before` and `after` relay samples, ordered as
  primary then standby. Each tuple counts successful upstream
  connections, bytes toward the router and bytes toward the client.
  Before the switch only the primary has connections and bidirectional
  traffic. Afterward the primary connection count cannot increase,
  although its existing tunnel can finish forwarding bytes. The standby
  must acquire a connection and carry bytes in both directions. The
  counters describe TCP traffic. The client receipt supplies the
  operation-level verification.
- Retain the `quorum-health-receipt` and `quorum-probe-receipt` lines
  and require exit zero with this final line:

  ```text
  PASS quorum-drill acknowledged=24 minority_rejected=4 read_only_verified=24 cold_verified_per_router=24 endpoint_failover=verified
  ```

## Monitor owner health separately

The drill checks `quorum-health` before the switch and after deliberately
stopping owner slot 1 later in the run. It requires the exact ordered
three-owner group, generation 1, three acknowledgements and zero repair
tickets. The first check requires three successful probes and exit zero.
The second requires exit 1 with a valid report, two successful probes
and a transport error or timeout for the stopped owner.

To take the same read-only sample on a separately operated disposable
catalog, use its original configuration and enrolled policy:

```sh
FORGE_MIRROR_ACKS=3 "$FORGE" quorum-health "$CONFIG" >"$HEALTH_JSON"
```

Record the exit status even if the file contains JSON. On a two-copy catalog
use `FORGE_MIRROR_ACKS=2`. See [quorum health operations](../../../../docs/QUORUM_HEALTH.md)
for interpreting a degraded report or an absent report after catalog
failure or revision change. Owner capability checks do not measure the
client's endpoint recovery or verify the bytes on each owner's disk.

This is controlled endpoint recovery for one client on loopback. The
primary read completes before the switch is armed. The evidence covers a
new connection and subsequent verified operations on the same channel.
In-flight RPC migration, ambiguous write recovery, production service
discovery or load balancer behavior, independent host loss, and power-loss
durability remain outside this drill.
