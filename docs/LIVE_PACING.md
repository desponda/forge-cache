# Live growth pacing

Pacing applies to the authority's background CAS inventory copy during
[`grow-live`](LIVE_GROWTH.md). The worker copies one moving object at a
time. Overlapping independent destination calls should shorten the copy
window when owner latency dominates. Reusing time spent waiting on I/O
should also reduce redundant pacing delays. Compare both effects against
foreground tail latency, refusal rate and resource use before attributing
an improvement to either change.

## Defaults and controls

- The worker uses one budget across source groups and 128-row inventory
  pages. It charges each moving object 1 ms plus its logical size at
  32 MiB/s, rounded up to a whole microsecond. It can retain up to 4 ms of
  pacing credit. An object costing more than the available credit waits for
  the difference, then dispatches as one object.
- The pace and burst are fixed. `FORGE_PREFILL_MIB_PER_SECOND` controls the
  distinct [prefill](NATIVE_CONFIG.md) command. `FORGE_CLUSTER_PARALLEL`
  continues to control ordinary routed operations. The copy worker selects
  its own degree of overlap from available shared capacity.
- Keep `FORGE_PREFILL_SOURCE=1` on the standard owners and follow the
  [live growth prerequisites](LIVE_GROWTH.md#before-starting). When the
  authority uses `FORGE_LOCAL_VERIFY=1`, destination checks use the
  existing pinned verifier and shared unary pool. Otherwise they stream
  verified bytes and use the shared read-body pool. The source always
  supplies the verified payload bytes.
- The accounting unit is one logical copy. Up to three destination writes,
  full readbacks, concurrent foreground operations and transport framing
  can increase actual traffic. This schedule does not enforce a wire or
  device bandwidth limit.

## Foreground reservation and destination failures

The worker waits for pacing without a transfer permit. For a payload
buffer, it polls for a slot for at most two seconds and takes one of the
four shared transfer slots only when at least two are free. A queued
foreground transfer retains its place. The worker reuses that buffer
across destination calls and releases it when the copy returns or is
cancelled. Action-triggered staging uses its existing foreground
admission and serial destination calls.

All three destination prechecks complete successfully or return a clean
`NOT_FOUND` before the copy can write anything. A capacity snapshot may
allow the prechecks to overlap. Every check still acquires its own
transport permit, so a foreground arrival can cause a check to refuse.
Only clean misses are eligible for a write.

The first two missing replicas may run together when check capacity
permits and all four shared upload-body slots are free. The worker
atomically reserves room for the pair and leaves two slots for
foreground work after admission. The reserve probe briefly takes all
four slots before returning two. A foreground try-acquire can refuse
during that handoff. When the pair cannot reserve capacity, a serial
write requires three free slots and takes one, with a two-second wait
bound. A third missing replica waits for successful write and readback
on both members of the pair. The existing HTTP/2 body accounting keeps
any outstanding bytes charged after cancellation.

Each per-object data or verifier RPC uses the existing five-second
per-owner deadline. A bad identity, corrupt content, wrong committed
size, failed readback, timeout or exhausted admission fails the copy.
Within a joined pair, the worker waits for both outcomes and reports an
error in member order. A successful sibling can leave an immutable
copy on disk. On retry the worker rechecks all three replicas and writes
only those still absent.

The authority publishes only after the copy and dependency audit
succeed. A copy failure before publication keeps the original layout
authoritative in both acknowledgement modes. Foreground two-ack
fallback and repair retirement follow the existing
[live-quorum rules](LIVE_GROWTH.md#expansion-with-two-acknowledgements).
The successful command's `writes` count covers copy writes whose
readbacks passed in that attempt. It does not count work from failed
attempts or report physical allocations.

## Verification and comparison

Run the focused Linux checks from the repository root.

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --bin forge-service \
  frontend::cluster::live::copy
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --test live_growth --test live_quorum
```

The focused fixtures check pacing arithmetic, foreground transfer
priority, upload admission, cancellation, corruption, timeout and exact
missing-copy counts on retry. The ignored `paired_fixed_peer_latency`
fixture compares serial and paired destination calls under a fixed
loopback delay. It isolates destination scheduling.

For an end-to-end comparison, use `3be108e` as the serial control and
the same seed, placement, service flags and volume conditions for the
candidate. Use the [persistent guest replay](GUEST_EXPANSION.md) for the
foreground schedule and direct replica audit. Include fresh destinations,
a retry with already copied objects and a case with a stalled owner.
Repeat separately for three-ack and two-ack operation. Record time from
append submission to publication, foreground progress and p99 during
verified copy activity, refusals, repair convergence, and block and
network traffic. Keep the per-owner byte audit and generation checks as
acceptance criteria. Single-host results leave the
[production gates](PRODUCTION.md#evidence-required-before-release) open.
