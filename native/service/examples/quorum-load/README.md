# Routed quorum load workload

`receipts` and `singletons` publish deterministic 4 KiB CAS objects through
two or more independent loopback routers sharing one quorum catalog.
Both audit the catalog and cross-read exact bytes. Each timed
`BatchUpdateBlobs` RPC carries up to 16 objects in `receipts` mode and
exactly one in `singletons` mode. Either mode can share commit work inside
the service. Both read back in batches of up to 16.

## Run a fresh arm in a Linux guest

Build on the guest architecture with the locked dependency cache. Stage
these matching binaries and compatible etcd and etcdctl v3 binaries in
`/host` in a disposable Linux guest. The [quorum setup](../../../../docs/QUORUM.md#start-a-disposable-cluster)
uses etcd 3.7.5.

```sh
cargo build --locked --offline --release --jobs 1 \
  --manifest-path native/service/Cargo.toml --bin forge-service --example quorum-load
```

The guest needs a private writable `/tmp` with at least 1 GiB available for
the three voter directories, six owner stores and evidence. Reserve the
loopback ports below, keep other clients and maintenance out of the guest,
and enforce a five-minute timeout at the guest launcher. Save the next
block as a shell script and run one arm per invocation. Run further arms
only after the guest has exited. Export the evidence directory and console
log before disposing of the guest.

```sh
#!/bin/sh
set -eu
umask 077
export LC_ALL=C
forge=/host/forge-service
load=/host/quorum-load
mode=${MODE:-receipts}
clients=${CLIENTS:-4}
first=${FIRST:-100000}
count=${COUNT:-1024}
owner_objects=${OWNER_OBJECTS:-4096}
case "$mode" in receipts|singletons) ;; *) exit 2;; esac
case "$clients" in 1|4|16) ;; *) exit 2;; esac
root=$(mktemp -d /tmp/quorum-load.XXXXXXXX)
printf 'evidence=%s\n' "$root"
config=$root/bootstrap
voters=19201,19202,19203
endpoints=http://127.0.0.1:19201,http://127.0.0.1:19202,http://127.0.0.1:19203
roster=voter1=http://127.0.0.1:19301,voter2=http://127.0.0.1:19302,voter3=http://127.0.0.1:19303

cleanup() {
    rc=$?
    trap - EXIT
    trap '' HUP INT TERM
    jobs -p >"$root/jobs"
    while IFS= read -r pid; do kill -TERM "$pid" 2>/dev/null || :; done <"$root/jobs"
    wait
    printf 'case_exit=%s evidence=%s\n' "$rc" "$root"
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM

clean() { env -i PATH=/usr/bin:/bin LC_ALL=C TMPDIR="$root" "$@"; }
quorum() { clean FORGE_MIRROR_ACKS=2 TOKIO_WORKER_THREADS=2 "$forge" "$@"; }
ready() {
    for attempt in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15; do
        grep -Fxq "127.0.0.1:$2" "$root/$1.out" && return 0
        sleep 1
    done
    printf '%s did not report readiness\n' "$1" >&2
    return 1
}

clean "$load" --help >"$root/help.out"
for slot in 1 2 3; do
    client=http://127.0.0.1:$((19200 + slot))
    peer=http://127.0.0.1:$((19300 + slot))
    env -i PATH=/usr/bin:/bin LC_ALL=C TMPDIR="$root" GOMAXPROCS=2 /host/etcd \
        --name "voter$slot" --data-dir "$root/voter-$slot" \
        --listen-client-urls "$client" --advertise-client-urls "$client" \
        --listen-peer-urls "$peer" --initial-advertise-peer-urls "$peer" \
        --initial-cluster "$roster" --initial-cluster-state new \
        --initial-cluster-token "${root##*/}" --log-level warn \
        --quota-backend-bytes 16777216 --max-wals 2 --max-snapshots 2 \
        >"$root/voter-$slot.out" 2>"$root/voter-$slot.err" &
done
attempt=1
until clean /host/etcdctl --endpoints="$endpoints" \
    --dial-timeout=1s --command-timeout=2s endpoint health \
    >"$root/voters-$attempt.log" 2>&1
do
    [ "$attempt" -lt 8 ] || exit 1
    attempt=$((attempt + 1))
    sleep 1
done
for slot in 1 2 3 4 5 6; do
    mkdir "$root/owner-$slot"
    env -i PATH=/usr/bin:/bin LC_ALL=C TMPDIR="$root" TOKIO_WORKER_THREADS=2 \
        FORGE_MAX_BYTES=33554432 FORGE_MAX_OBJECTS="$owner_objects" FORGE_MAX_PARTS=8192 \
        "$forge" "$root/owner-$slot" "$((19100 + slot))" \
        >"$root/owner-$slot.out" 2>"$root/owner-$slot.err" &
done
for slot in 1 2 3 4 5 6; do ready "owner-$slot" "$((19100 + slot))"; done

quorum quorum-init "$config" "$voters" 19101,19102,19103 19104,19105,19106 \
    >"$root/init.out" 2>"$root/init.err"
for port in 19000 19001; do
    env -i PATH=/usr/bin:/bin LC_ALL=C TMPDIR="$root" TOKIO_WORKER_THREADS=2 \
        FORGE_MIRROR_ACKS=2 "$forge" quorum-router "$config" "$port" \
        >"$root/router-$port.out" 2>"$root/router-$port.err" &
done
for port in 19000 19001; do ready "router-$port" "$port"; done
quorum quorum-health "$config" >"$root/health.json" 2>"$root/health.err"

status=0
clean "$load" "$mode" "$forge" "$config" 2 "$first" "$count" "$clients" 19000 19001 \
    >"$root/load.json" 2>"$root/load.err" || status=$?
printf '%s\n' "$status" >"$root/load.exit"
quorum quorum-status "$config" >"$root/final-status.json" 2>"$root/final-status.err"
exit "$status"
```

Save the script as `run-quorum-load.sh`. Run each command on a fresh guest.

```sh
MODE=receipts CLIENTS=4 sh ./run-quorum-load.sh
MODE=singletons CLIENTS=4 sh ./run-quorum-load.sh
```

Repeat at `CLIENTS=1` and `CLIENTS=16` to change concurrency. Keep the first ID, object count,
router order, enrolled ACK policy, quotas, volume type and guest allocation
fixed within each pair. One client writes through the first router and reads
through the second. Rotate the port order in alternate matched repetitions.

Run an explicit capacity-limited arm on a fresh guest.

```sh
MODE=singletons CLIENTS=16 COUNT=512 OWNER_OBJECTS=64 sh ./run-quorum-load.sh
```

The six owners together can hold at most 384 objects even before counting replication.
All 512 distinct objects cannot be durably acknowledged. Keep this arm
separate from the normal-quota concurrency comparison. Check the emitted
code counts before attributing a particular refusal to quota or RPC
admission. A successful reconciliation does not clear any refusal.

The exact CLI is
`quorum-load {receipts|singletons} FORGE CONFIG ACKS FIRST COUNT CLIENTS PORT_A PORT_B [PORT_C [PORT_D]]`.
Use absolute `FORGE` and `CONFIG` paths, distinct nonzero loopback router
ports, ACK policy 2 or 3 matching enrollment, clients 1, 4 or 16, and a
count between the client count and 4,096. The unsigned 64-bit ID range
must fit without overflow. Each client uses independent write and read
channels and has one RPC in flight. Contiguous disjoint ID ranges are assigned to routers
round-robin and cross-read through the next router. The connect, RPC and
overall deadlines are 4, 10 and 180 seconds. The driver caps CAS messages
at 96 KiB and reads catalog pages of at most 64 receipts.

## Interpret pressure, readback and reconciliation

The driver requires an empty active catalog and an exact missing set from
every router before timed writes. It performs one synchronized write wave
with no write retries, then reconciles the offered hashes and sizes
against a complete receipt inventory at a fixed catalog revision. The
post-write status must agree with that inventory. The concurrent
`cross_read` checks the union of acknowledged and cataloged IDs, including
objects that committed without a confirmed reply.

- Read `write.clients[].rpc.rpc_statuses` and `item_statuses` separately.
  A valid non-OK RPC leaves its items without a verdict. It does not prove
  the write failed to commit. A complete reply can include refused items
  even when its RPC status is OK. The recognized write pressure codes are
  `ABORTED`, `UNAVAILABLE`, `DEADLINE_EXCEEDED` and `RESOURCE_EXHAUSTED`.
  A malformed or incomplete unary response and a pinned member mismatch
  are fatal. An acknowledgement requires a matching item in a complete,
  successful gRPC response.
- `rpc_resource_exhausted_by_router` groups RPC-level refusals by contacted
  router port and by recognized status detail. `grpc_admission` can come
  from the router or a forwarded owner response. An unrecognized detail
  is `other`. Use owner-side evidence to attribute origin.
- Compare `acknowledged_items`, `catalog.committed_items`,
  `verified_items` and the three discrepancy lists
  `acked_without_receipt`, `committed_without_ack`, and
  `committed_without_verified_bytes`. A catalog audit error leaves
  `catalog` null and identifies the error in `catalog_error`. The
  concurrent readback then covers acknowledged IDs.
- `reconciliation` is a separate read-only pass over unresolved IDs. It
  uses the same opposite router, verifies the same exact digest, size,
  compression and bytes, and runs at most one RPC at a time. Each unresolved
  key is offered at most once. The pass leaves one second of the overall
  deadline for reporting. Its `verified_items` counts newly verified
  keys. Check `not_attempted_items`, per-client statuses and
  `unreconciled_keys` for anything still missing proof.
- Exit 0 requires every offered item to be acknowledged, cataloged and
  verified in the concurrent wave, zero repair tickets and no fatal
  observations. A recorded failed wave exits 1 even if reconciliation
  verifies every previously unresolved key. Setup, preflight and deadline
  errors can exit 1 without a JSON report. Preserve both output streams and
  the exit status. A rerun needs fresh stores and a fresh catalog.

## Compare measured phases

Use `write.elapsed_ns` for the synchronized write interval and
`cross_read.elapsed_ns` for the concurrent read interval. In each phase
retain the RPC count and nearest-rank p50, p95 and p99 from `rpc_ns`.
Samples include refusals. Compare timings alongside completions and
refusals. `wall_ns` includes setup, catalog audit and concurrent readback
inside the workload, before the separate reconciliation time.

Check `rpc_calls` against the sum of each client's planned calls. For
1,024 objects split evenly across 1, 4 or 16 clients, `singletons`
plans 1,024 write RPCs and `receipts` plans 64. Cross-read call counts
depend on the union of acknowledged and cataloged IDs per client.
The singleton report provides both phase plans in `rpc_plan`.
Compute useful write throughput from
`catalog.acknowledged_commit_bytes_per_second`, which counts only bytes
with both a timed acknowledgement and an audited receipt. These are
logical bytes. Router results and catalog receipts cannot establish
physical copies, device writes, or recovery across failure domains.

## Exact corpus

For each unsigned 64-bit ID from `FIRST` through `FIRST + COUNT - 1`, start
the buffer with the ASCII bytes `forge-quorum-load-v1`, one zero byte,
and the ID encoded as eight little-endian bytes. Use unsigned 64-bit
arithmetic for the generator below, with addition and multiplication
wrapping modulo 2⁶⁴ and logical right shifts.

```text
state = id XOR 0x08749f732a8da4ea
until at least 4096 bytes are available:
    state = state + 0x9e3779b97f4a7c15
    x = (state XOR (state >> 30)) * 0xbf58476d1ce4e5b9
    x = (x XOR (x >> 27)) * 0x94d049bb133111eb
    append eight little-endian bytes of (x XOR (x >> 31))
```

Use only the first 4,096 bytes. The REAPI digest is lowercase hexadecimal
SHA-256 over those bytes with `size_bytes=4096`. ID zero has digest
`7147816e2988029fb21b6b455bb4e9760286cd952f918664c7b762ddc6ec08fe`.
The workload checks that its requested IDs produce distinct digests.
This is logical fixture distinctness and establishes no physical uniqueness.

## Legacy routed replay

`quorum-load PORT_A PORT_B FIRST COUNT CLIENTS` runs the original routed
replay with 2–8 lanes and a shared channel per router. It checks the first
write, cross-reads, replays acknowledged writes as duplicates through the
other router, then cross-reads again. A partial write can pass if both
routers make progress and all original acknowledgements verify. An
ordinary cluster can pass this mode. Use a catalog-audited mode for the
quorum and capacity comparisons above.
