# Reuse space on a dedicated large owner

Use this opt-in procedure on the trusted loopback catalog host after
[protected large receipt retirement](LARGE_RECEIPT_PRESSURE.md). It applies
to active, unmarked, protected v5 shared-large catalogs with two
acknowledgements. `quorum-large-sweep` removes selected manifests from **one
stopped owner**. Repeat the checks independently for each enrolled copy you
intend to sweep. The [standard sweep](QUORUM_TURNOVER.md#optional-sweep-of-one-stopped-owner)
uses a separate command and format.

## Before stopping an owner

- Complete protected retirement and its grace interval. Save the exact
  retired `HASH SIZE` pairs and confirm their absence in a current receipt
  inventory. Follow `next_cursor` to exhaustion. An older absence report
  cannot authorize a sweep after a writer republishes the digest and size.
  A client holding an earlier action result can get `NOT_FOUND` on a
  download deferred past withdrawal, even if another owner still has the
  bytes. Allow for the longest supported delay before retiring receipts.
- Estimate repair demand during the stop. Check the returning owner's
  byte, object and part headroom. Reserve space for writes accepted while
  it is away. If the owner is already full, plan for the largest missing
  object and its placement before allowing new uploads. Pause writes if
  a safe fit cannot be established. Reads can continue on the survivors.
- Use the original bootstrap and recorded volume identity. Verify active
  placement, the ordered owner pins, complete capacity and zero repair debt.
  Choose the exact enrolled port and original directory. Confirm both
  survivors in that triple, the original voter quorum and compatible routers
  are healthy. Coordinate to keep placement and other receipt maintenance
  idle. Avoid the sweep when workloads cannot tolerate losing redundancy
  on that triple for the duration of the audit and restart.
- Install a binary that supports sparse large volumes before sweeping.
  The first actual removal persists the new owner format on that volume
  while keeping its original member pin. This is a one-way format change.
  Keep the existing large-owner settings and quotas for the sweep and restart.
  Do not use standard gap-reuse flags, recreate the volume, or roll the owner
  back to a binary that lacks the new format.

Set `service` and `CONFIG` to the absolute executable and original bootstrap
paths. Set the three quota variables below to the values from the stopped
owner's configuration. Defaults are 1,073,741,824 bytes, 65,536 objects and
262,144 parts. Keep the enrolled acknowledgement setting.

```sh
quorum() {
    env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
        FORGE_MAX_BYTES="${FORGE_MAX_BYTES:?set owner byte limit}" \
        FORGE_MAX_OBJECTS="${FORGE_MAX_OBJECTS:?set owner object limit}" \
        FORGE_MAX_PARTS="${FORGE_MAX_PARTS:?set owner part limit}" \
        "$service" "$@"
}
quorum quorum-status "$CONFIG"
quorum quorum-capacity "$CONFIG"
```

## Stop, fence and sweep

Stop only the selected owner. Confirm that its process has exited and its
listener is closed. Keep it stopped throughout the sweep. For an installed
[team kit](TEAM_CACHE.md), use the exact unit and port for the selected slot.

```sh
systemctl --user stop "$UNIT"
systemctl --user show "$UNIT" --property=ActiveState,MainPID,ControlPID,Result --all
ss -H -ltn "sport = :$PORT"
quorum quorum-status "$CONFIG"
```

For the kit, require an inactive unit, both PIDs zero, a successful stop
and no listener. Take `GENERATION` and `REVISION` from the new status report
after the stop. Use the CONFIG `revision`, and confirm active state, the same
ordered placement, v5 protection and an empty `marked_receipts` array. Partial
capacity with only the selected owner missing is expected at this stage.

Set `DIRECTORY` to the stopped owner's original store directory, and pass
one to 16 exact digest and size pairs. Use distinct lowercase SHA-256 digests
and canonical decimal sizes from 1 through 134,217,728 bytes. Each pair must
come from the retired cohort and belong to that owner's group.

```sh
quorum quorum-large-sweep "$CONFIG" "$GENERATION" "$REVISION" \
    "$PORT" "$DIRECTORY" "$HASH" "$SIZE"
```

The command holds the segment and index exclusively. It verifies the enrolled
member before any recovery cut and audits the local store. It checks the
pinned survivors before and after the audit. It requires the receipt and
repair ticket to be absent before and after advancing the CONFIG revision.
The barrier fences old acknowledgements.
An upload accepted by the surviving owners after the fresh absence check
must record repair debt for the stopped owner. Writes needing all three
copies can fail during this window.

The local commit removes only the selected manifests and chunks whose last
local reference was removed, with accounting and the owner format marker in
the same commit. Tail trimming follows that commit. A small cohort bounds
the selection, while the audit still covers the retained store.

## Resolve uncertainty and reopen

If the command refuses, times out, is interrupted or loses its reply, keep the owner
stopped until the command has exited. Capture the status, inventory and
diagnostics again. A failure can follow a committed CONFIG barrier or
local removal. In particular, a writer can restore a receipt during the
audit. The second absence check then refuses removal after the barrier
has advanced CONFIG. Re-establish the expected placement and pins, check current
receipt and debt state, and resolve any local integrity or storage error
before retrying. Use a fresh CONFIG revision and fresh absence checks for
the same exact pairs. If a receipt has returned or repair is pending,
preserve the copies and let the same owner rejoin for repair. Never truncate
the segment, reset the store or edit catalog rows by hand.

Relaunch the same directory at the same port with the existing large-owner
configuration and `FORGE_REQUIRE_EXISTING_STORE=1`. For an installed unit,
use its existing strict-start path.

```sh
systemctl --user start "$UNIT"
quorum quorum-health "$CONFIG"
quorum quorum-capacity "$CONFIG"
quorum quorum-status "$CONFIG"
```

Wait for complete health and capacity, the original member pin and zero
pending repairs before touching another owner. Verify known retained bytes
directly and representative live action outputs through a router. For a
swept pair that remains unpublished, confirm local absence on the swept owner.
A later valid publication may restore it through normal repair or a new upload.

A healthy owner can still be full. If repair debt stops falling, inspect
the pending object sizes and owner capacity. Each missing set must fit
at the end or in a single eligible gap. A reachable owner that refuses a
write for lack of space can block that write even with two healthy
survivors. Keep all copies and the repair tickets. Restore sufficient
headroom and verify that the pending count reaches zero before proceeding.

Sparse serving reopen verifies live chunk bytes, canonical manifests and
reference coverage before allowing reuse. It refuses overlapping or
out-of-bounds extents and more than 262,144 live manifest parts. Repeated
chunk references count as separate parts. Any lower configured part limit
still applies.

Reopen remembers the single largest gap after rounding its start up and
its end down to 4 KiB boundaries. This reserves every block that contains
any live data, even when a neighboring extent was removed. Only new
large streamed uploads over 16 MiB and through 128 MiB, and buffered CAS
objects through the 16 MiB object limit, can use the gap. Buffered
admission prefers the segment end. Larger staged uploads prefer the gap.
All unique missing chunks of one object must fit together in one of
these regions. A manifest may also refer to existing chunks elsewhere.
A BatchUpdateBlobs request can place one object at the end and another
in the gap. Both regions must sync before the shared index commit. Gap-backed buffered
work is limited to 16 MiB of unique missing chunk bytes and the configured
part limit, capped at 262,144 parts. Existing chunks do not consume gap
bytes, but each manifest reference still counts against the part limit.

Gap bounds are rounded inward to 4 KiB blocks at reopen. Each successful
gap commit advances by the rounded-up size of the newly written bytes, so a
partial final block remains reserved. An 8 KiB object uses two whole blocks
and incurs no alignment padding. Gap writes and payload sync precede
manifest publication. Read leases block retirement and trimming. Reopen
proves the gap is outside all live manifests before serving reads, so new
readers can continue during reuse. If replay stops after writing a group,
the owner refuses further writes until reopen. New large reads still
verify intact objects on either side of the failed write. Their readers
exclude every touched block, including padding. Reads leave payload
allocation unchanged.

The sum of free bytes across all gaps cannot determine admission. If the
eligible gap cannot fit the missing chunks in whole blocks, the upload
needs sufficient append headroom. If neither placement fits, the owner
refuses the write. Object and part limits and filesystem space checks
continue to apply.

Track catalog slots, segment length, allocated filesystem blocks and
successful refill separately. Interior space can remain allocated, and
fragmentation or alignment can prevent reuse for a particular upload.
Record owner downtime, audit and reopen duration, foreground refusals and
repair lag with the result. This manual sweep provides no automatic
eviction or guarantee of physical disk relief. [Production gates](PRODUCTION.md#space-pressure-and-diagnostics)

## Verification

Run these Linux fixtures from the checkout root.

```sh
cargo test --offline --locked -j1 --manifest-path native/service/Cargo.toml \
  --lib large_retirement
```

The fixtures exercise shared chunks, exclusive locks, wrong-pin and
wrong-size refusal, retry, strict reopen, and refill at a fixed segment
length. They also check that corruption in a surviving extent blocks
sparse reopen. The [three-voter fixtures](VERIFICATION.md#retire-and-refill-a-dedicated-large-owner)
withdrew a 24 MiB + 37 byte object after the grace period and admitted a
new 16 MiB + 53 byte object without extending the segment. An early trial
found that an unpublished copy on an unrelated shard could be selected.
The worker now checks each digest against the current placement. Both
single and mixed wrong-group selections leave the owner untouched.

In a separate three-voter trial an 8,192-byte object occupied the
interior of a full 16,384-byte owner segment. After protected withdrawal
and a stopped sweep, a routed BatchUpdateBlobs call put 8,192 fresh
bytes in that gap without extending the file or changing the owner pin.
Both survivors had spare capacity. All three pinned copies returned
the new bytes. The swept owner returned them again after a second strict
reopen. The trial took 63.82 seconds including the 60-second grace.

A separate Linux fault test interrupted an end append after the interior
write had synced. Neither new manifest appeared on strict reopen. The
original live data survived and a retry used both regions. These trials
establish reuse and publication order. Device operations, physical block
release and power loss require separate measurements.
