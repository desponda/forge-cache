# Live expansion in the persistent guest lab

One router guest appended a second three-owner group while serving CAS
traffic. Seven ARM64 Linux guests used separate ext4 virtual volumes on
one physical host. The run used experimental source revision
`30a176e803c5f4245b2d7f0b4659dd09d160c4e5`, Alpine Linux
`7.3.9-0-virt`, and the versioned `guest-load-v1` and
`guest-load-scale-v1` workloads. The saved logs identify the guest
kernel and workload versions. Record the Rust toolchain, guest images
and launcher version for a repeat, since the saved logs omit those versions.

## Prepare the isolated lab

Reuse the [guest disk lab](GUEST_DISKS.md) with seven guests and already
mounted, disposable volumes at `/data`. Record the link, port, guest and
volume assignments and keep them fixed across phases. Use the first six owner links from the
[guest scale lab](GUEST_SCALE.md). The router client listener is
`127.0.0.1:19000`. The original group uses ports 19101–19103 and the
incoming group 19104–19106. Router and owner addresses are
`192.0.2.(1+4n)/30` and `192.0.2.(2+4n)/30` for link index
`n = 0..5`. Keep the links isolated.

Use the experimental revision and its cached dependencies to build for
Linux ARM64. Make these binaries available on the guest PATH.

```sh
CARGO_BUILD_JOBS=1 cargo build --locked --offline --release \
  --manifest-path native/service/Cargo.toml --features guest-lab \
  --bin forge-service --example guest-load --example guest-usage \
  --example disk-deltas
```

Use supervised background processes with bounded readiness and phase
waits. Capture complete guest output and reject nonzero exits. Keep the
router's action volume and the six owner volumes together at clean phase
boundaries. The host launcher and guest images are separate lab assets.

## Append one group while serving

1. Start six standard owners. Use fresh stores for this phase, with
   `FORGE_PREFILL_SOURCE=1 forge-service guest-owner /data/store PORT`
   on each owner. Start the router with
   `FORGE_MIRROR_ACKS=3 FORGE_CLUSTER_PARALLEL=1 forge-service guest-router /data/actions 1`.
   Require generation 1 and three responding members from
   `forge-service guest-health /data/actions`. The new group is running
   but outside the serving layout.
2. Run `guest-load scale seed 19000 0 512 1`, then
   `guest-load verify 19000 0 512` on the router guest. Keep the router
   running. Save the original `members.v1` bytes and start
   `forge-service grow-live /data/actions 1 1 19104,19105,19106` there
   as a supervised background command. The two numeric arguments are
   the expected generation and appended weight.
3. Before issuing foreground traffic, require a destination progress
   witness. The recorded harness watched owner 19106's segment become
   nonempty and signaled the router guest. Bound this wait and fail if
   the growth command exits before that signal. Use the router guest's
   monotonic clock for the command start, observed progress and later
   marks.
4. With the growth command outstanding, run
   `guest-load scale verify 19000 0 128 2` in the background and
   `guest-load scale seed 19000 512 64 1` alongside it. Wait for both
   to succeed. Run `guest-load verify 19000 512 64` for exact readback
   before cutover. Require the saved `members.v1` to still match
   byte for byte and the growth child to still exist at this checkpoint.
   Any foreground RPC failure, missing bytes, or early publication
   invalidates this overlap trial.
5. Wait for successful growth completion with a bounded deadline.
   Require generation 2, weights 1 and 1, and 32,768 buckets and three
   responding members in each group. Check the committed ports with
   `forge-service inspect-cluster /data/actions` and
   `forge-service guest-health /data/actions`. Through the same router
   process, run `guest-load seed 19000 576 64` and
   `guest-load verify 19000 0 640`. Stop the services cleanly and
   retain the complete seven-volume set.

The live path pins the incoming owners and validates their inventory
support before copying. It drains old-only handlers, writes moving
foreground blobs to the incoming triple before the source triple, and
walks the old inventory before publishing the new membership. The
transition shares the normal transfer budgets. On failure, preserve the
action and owner volumes and inspect the committed generation before a
retry. The foreground trial covers a finite sequence during an active
transition. The progress witness is a file-length observation, and
there is no per-RPC proof of overlap with an individual copy operation.

## Reopen and audit each replica

Reboot all seven guests with their preserved volumes. Before opening each
store, check its mounted volume against the recorded guest-to-volume
assignment. Use `FORGE_REQUIRE_EXISTING_STORE=1` on the six owners and on
`forge-service guest-router /data/actions 2` to refuse missing store
state. A different initialized volume can satisfy the startup check.
Keep the same ports, owner prefill setting and router parallel setting.
Require generation 2 and full guest health, then run
`guest-load verify 19000 0 640`. Issue no seed or repair commands.
Check that the captured boot IDs changed and that all guests exited
successfully.

For the direct audit, use another fresh boot of the same volume set after
the services have stopped cleanly. Check the mounted volume assignments
again and leave the router service stopped.
Start only `FORGE_REQUIRE_EXISTING_STORE=1 forge-service /data/store 19090`
on each owner to read its own volume through guest loopback. Run these
checks on every member of the indicated group:

| Owner group | Seed and foreground range | Post-publication range |
| --- | --- | --- |
| Original, 19101–19103 | `guest-load verify 19090 0 576` | `guest-load audit-append 19090 576 64 0 1` |
| Incoming, 19104–19106 | `guest-load audit-append 19090 0 576 1 1` | `guest-load audit-append 19090 576 64 1 1` |

`audit-append` computes the independent weighted placement. It requires
exact bytes on the selected final group and empty `NOT_FOUND` replies
for keys assigned elsewhere. The original group's first check
deliberately requires every earlier blob, including the historical
copies moved to the incoming group. This audit bypasses router fallback.

## Recorded evidence

Each blob is 128 KiB and a full 16-item batch carries 2 MiB. The initial
seed (`guest-load-scale-v1`) acknowledged 512 blobs in 3,063.91 ms.
The serial readback (`guest-load-v1`) verified them in 580.83 ms. The
router's monotonic markers put first observed destination growth 0.20 s
after the growth launch marker, exact foreground readback complete at
1.07 s, and publication observed at 15.18 s. The first complete post-publication
routed verification finished at 16.43 s from the launch mark. The marks
have 0.01 s resolution and include the runner work between checkpoints.
The client reports time each command separately. Scale elapsed time
includes lane connections. Serial elapsed time begins after the
connection is established. Both include batch preparation and response
validation. RPC latency covers the individual client call.

| Foreground work | Workload | Blobs | RPCs | Client elapsed | Observed RPC p99 |
| --- | --- | ---: | ---: | ---: | ---: |
| Two-client verified reads | `guest-load-scale-v1` | 128 | 8 | 109.66 ms | 25.25 ms |
| Acknowledged writes | `guest-load-scale-v1` | 64 | 4 | 785.95 ms | 198.36 ms |
| Exact write readback | `guest-load-v1` | 64 | 4 | 77.23 ms | 15.34 ms |

Each p99 above is the highest observed RPC latency in its small sample.
The grow command reported 562 scanned rows, 295 moving rows,
38,666,240 logical bytes, 804 destination writes, and zero action rows.
These are copy-walk counters. An independent replay regenerated the
deterministic payloads, hashed them, and routed each digest using its
first two bytes as a little-endian bucket index. The equal-weight append
keeps the first 32,768 buckets in placement rank order on the original
group and assigns the remaining buckets to the incoming group.

| Write cohort | Original group | Incoming group |
| --- | ---: | ---: |
| Seed, indices 0–511 | 244 | 268 |
| During transition, indices 512–575 | 28 | 36 |
| After publication, indices 576–639 | 32 | 32 |
| Total | 304 | 336 |

The 804 destination writes are consistent with three copies for each of
the 268 seed keys assigned to the incoming group. The aggregate
copy-walk counters do not identify the individual keys it scanned.
Routed verification read all 640 blobs and 83,886,080 exact bytes in
660.72 ms. After reboot it verified the same range in 810.04 ms.

| Direct audit, per owner | Earlier exact hits | Later exact hits | Expected misses |
| --- | ---: | ---: | ---: |
| Original group | 576 | 32 | 32 |
| Incoming group | 304 | 32 | 304 |

The final routed distribution was 304/336. The direct audits on six
owners verified 2,832 copies totaling 371,195,904 bytes, including 912
historical copies on the original group. They also verified 1,008
expected absences. Use the partial-group report's `verifiedBytes`
field for successful payload. Its `totalBytes` includes requested misses.

The expansion phase recorded 437,551,104 guest-block write bytes and
3,054 flushes across the six owners. Their process write counters
totaled 413,982,720 bytes. The direct audit on the separate
reboot recorded 371,216,384 guest-block read bytes across the owners and
no guest-block writes during that sampled interval. The saved evidence
does not establish cache state. These virtual-device counters bracket
guest workload phases after the initial process start and end before
service shutdown. Process counters are separately attributed by Linux.
The expansion owner samples include seed, growth and later writes.
The router's expansion sample starts after the initial seed verification.
The logged amplification denominator was zero, so the run has no
write-amplification result. None of these counters measure host device
traffic. The largest end-of-phase lifetime RSS high-water marks were
16,540 KiB for the router, 13,792 KiB for an original owner and
12,324 KiB for incoming owner 19106 (guest 7). These are individual
process peaks.

To reproduce the expansion totals from the saved `node1.log` through
`node7.log`, run the offline receipt checker from the repository root.
Set `EXPANSION_LOG_DIRECTORY` to the expansion phase's log directory.

```sh
CARGO_BUILD_JOBS=1 cargo run --locked --offline \
  --manifest-path native/service/Cargo.toml --example guest-expansion-cost \
  -- "$EXPANSION_LOG_DIRECTORY"
```

The checker reconciles reported process and block counters for the
complete roster. The saved runner defines the sampling intervals, and
the output reports guest counters.

This is one successful CAS-only append with planned clean restarts on a
single physical host. It verifies the recorded corpus and its expected
replicas. Crash and power-loss recovery, sustained contention, action
migration with populated data, and independent host failure domains
remain outside this run. [Production gates](PRODUCTION.md#evidence-required-before-release)

## Reopen without the original owners

Start a new set of guests from a copy of the six owner volumes and the
router volume saved after the clean generation-two reopen. Leave the
three original storage processes stopped for the entire run. Start
only ports 19104–19106 with the same strict owner settings as above,
then strictly reopen the router with two groups. Use
`forge-service inspect-cluster /data/actions` to confirm generation two
and both 32,768-bucket groups. No writes, prefill, or repair commands
are needed. The earlier experimental client lacks this workload. Build
the current verifier separately.

```sh
cargo build --release --locked --offline --features guest-lab \
  --manifest-path native/service/Cargo.toml --example guest-load
# On the router guest with the newly built client on PATH
guest-load verify-moved 19000
```

With the pilot service binary and client revision `12496ca`, this
separate reboot read all 336 expected incoming keys on one router
channel, including 268 from the seed, 36 from the overlapping writes,
and 32 from after publication. The 22 batch reads checked 44,040,192
bytes. All seven guests exited cleanly. The launcher recorded no dropped
frames. The runner establishes which processes were absent. The client
checks exact replies for the selected digests and refuses an unexpected
cohort count. This exercise rules out relying on historical copies in
the old group for those keys. It does not test availability of keys
still assigned to the stopped group or simulate losing the physical host.
