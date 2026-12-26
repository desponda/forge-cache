# Measure the cost of one large replica repair

Use one fixed-placement [large two-ack authority](LARGE_REPAIR.md) and
three pinned owners on an isolated Linux loopback guest. Keep the service
build, limits, ordered ports and volume identities with the results. Use
fresh private stores and enough space for the payload, indexes and scratch.
Put evidence files and build output outside the measured data volume.

## Expected payload accounting

Use two deterministic objects with distinct SHA-256 digests. Let the
healthy control be a 256 KiB singleton ByteStream write and the outage
object be 16 MiB + 37 bytes. Save both exact lengths and digests before
sending either request. Acknowledged copies refer to durable owner replies
for that payload. The following model assumes a clean successful attempt
in each window and exactly one missing copy at rejoin. The repair row is the
default full-stream path, with `FORGE_LARGE_REPAIR_VERIFY` unset.

| Window | Client → authority payload | Authority → owner payload | Owner → authority payload | Authority scratch payload |
| --- | ---: | ---: | ---: | --- |
| Healthy control write | 262,144 B | 786,432 B across three writes | 0 B | Buffered upload |
| Outage write | 16,777,253 B | 33,554,506 B across two writes | 0 B | Write 16,777,253 B, replay 33,554,506 B |
| Repair with one absent object on the returned owner | 0 B | 16,777,253 B to the returned owner | 50,331,759 B across three full verified reads | Write 16,777,253 B, replay 16,777,253 B |

During the outage, use a stopped owner that cannot accept the replay.
The two survivors commit before the authority records one obligation for
16,777,253 logical bytes. Repair first probes all three original pins.
It fetches one full verified source into scratch, verifies the other
survivor, observes an exact miss on the returned owner, then replays the
sealed scratch file to that owner. A full verified destination readback
precedes durable ticket retirement. The clean attempt has four owner
read calls, including the miss, and one owner write. If the returned
owner already has the correct bytes, three full verifications can retire
the ticket with zero upload payload. An unreachable pin can fail before
any payload fetch. Failed or repeated attempts may transfer bytes while
the original ticket remains queued. Framing, status messages, pin
probes and connection traffic are outside the table.

Each large write that reaches an owner also stages a full object on
that owner's filesystem. The owner scans that staged input and rereads
the missing chunks before appending and syncing them, then commits the
index before replying. CDC and deduplication determine new segment bytes.
Full large reads authenticate the complete object at the owner before
streaming verified rereads. Consequently even a clean RPC payload total
does not count file reads or writes. See [large owner I/O](LARGE_OBJECTS.md#capacity-and-transfer-cost).

## Owner-local verification of large repairs

An ordinary shared-large repair can verify the other owners in place after
sealing one complete, verified source. [Enable it on the repair router](LARGE_TEAM.md)
with `FORGE_LOCAL_VERIFY=1` and `FORGE_LARGE_REPAIR_VERIFY=1` only after
enabling owner verification on all pins. This setting is off by default.

For a missing object of size `S` above 16 MiB, the clean default path
downloads three complete copies and uploads one. The opt-in path downloads
one and uploads one. The receiving owner still verifies the entire new
object before ticket retirement. Deduplication can affect physical writes.

### Measured transfer

The [matched guest procedure](../native/service/examples/verify-load/SHARED_REPAIR.md)
ran in four fresh ARM64 Linux guests on a single host, alternating the order
of two pairs. Each restored one missing 16,777,253-byte object. The same
release binaries ran in all four guests. The totals below include both
directions of all three router–owner TCP connections, including framing,
startup and the initial miss. Time includes router startup and polling.

| Run | Proof mode | Forwarded bytes | Elapsed |
| --- | --- | ---: | ---: |
| 1 | Streamed | 67,177,331 | 2.101 s |
| 2 | Owner-local | 33,594,729 | 2.098 s |
| 3 | Owner-local | 33,594,537 | 2.099 s |
| 4 | Streamed | 67,177,444 | 2.115 s |

Each run retired exactly one ticket. All three direct reads and all three
strict reopens returned the exact bytes. The router saw no foreground
payload requests in the window. The roughly 50% traffic reduction applies
to this repair shape. These observations cannot establish a recovery-time
improvement, physical device savings, CPU cost or behavior under contention.
The remote checks still read and verify every byte locally. Repeat with
persistent volumes, concurrent foreground traffic and device counters.

### Check takeover and a full returning volume

With trusted local Linux etcd and etcdctl binaries in `FORGE_TEST_ETCD`
and `FORGE_TEST_ETCDCTL`, run these controls serially from the repository
root on disposable scratch with at least 768 MiB free.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test quorum_pool -- compact_pool compact_repair_capacity \
  --ignored --test-threads=1
```

The pool test stops the publisher and hands one pending repair to two
workers with separate scratch directories. The capacity test brings
back the original owner at its byte limit. All three members can answer
even while the ticket remains open. Check free space and the repair
count together. Another group accepts a healthy write while the first
group waits. Raising the quota on the original volume lets repair finish.
Both tests verify the contents after the owners reopen.

## Run and record separate windows

1. Start the three fresh owners, then start the authority with
   `FORGE_MIRROR_ACKS=2`, `FORGE_CLUSTER_SPOOL_DIR` and
   `FORGE_INVENTORY_PORT=0`. Keep router RAM and additional traffic off.
   Save the actual loopback metrics address and confirm generation 1,
   group 0, zero entries and zero bytes. Capture a baseline. Upload the
   healthy control once and take the end snapshot before the audit reads.
   Check exact bytes and terminal success on all three owners.
2. Stop and reap one owner. Capture a new baseline after it exits. Send
   the outage object exactly once and require committed size 16,777,253.
   Capture the end snapshot before payload readbacks. Require one exact
   durable obligation in group 0 and a complete `QueryWriteStatus` for
   that upload. Verify exact bytes directly on both survivors. Keep any
   attempt, refusal or ambiguity in the workload ledger.
3. Stop all foreground requests and take the rejoin baseline before
   reopening the original volume strictly on its recorded port. Wait
   up to 45 seconds for a successful status with the same generation
   and zero entries and bytes. Confirm one repair completion on the same
   authority process, then take the end snapshot. A rejoin window includes
   owner startup, background pacing and sampling delay. If attribution
   matters, use a separate matched no-debt rejoin as a control. Capture
   any repair failure or deferral and label that window as containing
   retries or contention. Audit exact full bytes, digest, length and clean
   terminal status through the authority and directly on every pinned owner
   after measurement. Recover the same volumes and repeat the audit
   separately if testing restart durability.

For the status and metrics snapshots, use the same host user and the
inventory address printed at authority readiness.

```sh
forge-service repair-status "$ACTIONS"
curl --fail --silent --show-error --max-time 5 "http://${INVENTORY_ADDR}/metrics"
```

Allow at least a second between status probes. Retain failed samples and
treat busy, unknown generation or unverified membership as incomplete
evidence. On a clean run the group 0 deltas are +1 for
`forge_mirror_degraded_write_items_total` in the outage-write window and
+1 for `forge_mirror_repair_completions_total` in the rejoin window.
Also save `forge_mirror_repair_failures_total` and
`forge_mirror_repair_transfer_deferrals_total`. Take deltas only from a
single authority process lifetime. No existing metric gives per-repair
payload byte counts. The foreground mirror read counters exclude worker
reads. Completion can include zero uploaded bytes, and a degraded event
can precede client receipt. Use the exact client ledger, pinned byte audit
and [repair-status](REPAIR_STATUS.md) together. [Counter definitions](MIRROR_METRICS.md)

## Identify the resource being measured

- The authority admits four active transfers and up to 16 foreground
  transfer waiters. The worker visits at most 16 tickets per page and
  tries to acquire a transfer while leaving one spare at admission. A
  stalled primary can admit one assist from a different group. A large
  primary's assist must fit the buffered path. The repair delay per
  selected ticket is `10 ms + ceil(size / 32768) ms`, which is 523 ms
  for this outage object before owner work. This delay is no estimate
  of observed recovery time or a sustained repair rate.
- Foreground and worker scratch share two authority slots and 256 MiB
  of declared length. The worker can hold one slot and reuses the same
  verified file for repair replay. It initially leaves room for one
  maximum foreground file, can borrow the last available slot after
  50 ms, and waits up to two seconds subject to the copy deadline.
  Each owner separately allows two 128 MiB staging files. Cancellation
  can leave a reservation charged until blocking I/O finishes and
  drops its last reference. With one repair and two disjoint, entirely
  unique fixtures, budget three durable copies of both objects plus one
  outage-sized authority file and one outage-sized returning-owner file.
  That is 84,672,697 logical file bytes before indexes and filesystem
  headroom. Include anonymous files in space accounting.
  An empty directory listing yields no scratch high-water measurement.
- Use isolated loopback RX or TX for aggregate wire traffic and count
  just one direction. For process I/O, save `/proc/PID/io` on matching
  process lifetimes. Read the authority and each owner's RSS high-water
  and guest memory pressure separately. A newly reopened owner has a
  new PID, so capture the first available sample and disclose any
  initial unobserved interval.
- Save segment and index apparent sizes, allocated blocks and filesystem
  free space before and after each window. The [capacity dashboard](CAPACITY.md#committed-local-cluster)
  can collect pinned owner snapshots outside the windows when enabled
  with `FORGE_CLUSTER_DASHBOARD=1` and large inventory on the owners. An unavailable
  owner has unknown capacity. Scratch lives outside the owner quota.
  To measure guest block traffic, capture the same isolated data
  device's `/sys/class/block/<device>/stat` before and after a window.
  Use the [disk-deltas example](../native/service/examples/disk-deltas.rs)
  with `BEFORE AFTER LOGICAL_BYTES`. State the denominator explicitly
  or use zero to omit the ratio. Record how writeback was drained at
  each boundary, including the cost of any explicit sync. Report shared
  device totals once. Page cache, redb, writeback and filesystem activity
  affect these observations. Guest block counters cannot establish
  physical media writes or power-loss durability.

The existing Linux controls exercise process recovery and the repair
RPC sequence. They do not gather the measurement windows above.

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked --release \
  --manifest-path native/service/Cargo.toml --test large_two_ack
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --bin forge-service \
  frontend::cluster::repair::large::tests::
```

This protocol isolates one operation on one physical host. Sustained
foreground p99 and refusals during repair, hard memory and space limits
under concurrent load, and recovery across independent hosts and disks
remain [production gates](PRODUCTION.md).
