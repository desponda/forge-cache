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

Before pacing each moving inventory key, the worker checks for active
foreground ByteStream writes, batch CAS updates or action updates on the
bridged authority. When writers are active it yields for 75 ms at most
once per 250 ms, measured between the starts of successive turns.
The timer spans all groups and pages. An earlier per-object delay would
have cost over 40 minutes of requested sleep across 32,768 moving keys
under continuous writes. No transfer slot is held during either the
writer turn or the pacing wait. The writer count is a scheduling hint.

The worker polls every 25 ms for up to two seconds to take one of the
four shared transfer slots while leaving at least one free. At timeout
it tries once to take one idle slot, even if it is the last one. A queued
foreground transfer retains its place. If the final try fails, the copy
fails with `RESOURCE_EXHAUSTED`. The worker holds the transfer permit
from the source read through destination prechecks, any upload admission
waits, writes and readbacks. It keeps one verified source payload and
reuses it across destination calls. The permit and payload release when
the copy returns or is cancelled. Action-triggered staging uses its
existing foreground admission and serial destination calls.

All three destination prechecks complete successfully or return a clean
`NOT_FOUND` before the copy can write anything. The prechecks overlap
when the shared check pool shows at least four free slots. Every check
still acquires its own transport permit, so a foreground arrival can
cause a check to refuse. Only clean misses are eligible for a write.

The first two missing replicas may run together when more than two
check slots and all four shared upload-body slots appear free. The
first call takes one shared slot. The second uses one extra body permit
owned by the live coordinator. Both borrow the same payload. The shared
admission gate takes just one slot when at least three are free.
Foreground requests can immediately take the remaining slots, so the
initial sample of four is only a fanout hint. An older cancelled request
holding the extra permit forces serial work, even across growth attempts.
The extra slot can keep one more framed HTTP/2 request in flight. Every serial
background write polls every 25 ms
for up to two seconds to take one upload slot while leaving two free.
At timeout, the standard-object path tries once to take one idle upload
slot, even if it is the last one. The large-object path keeps the reserve
through timeout. If admission fails, the copy fails with
`RESOURCE_EXHAUSTED`. When the pair runs, a third missing replica waits
for successful write and readback on both members of the pair. HTTP/2
body accounting keeps outstanding upload bytes charged independently
after cancellation. The coordinator keeps a weak reference to the
shared charge until HTTP/2 releases its last DATA frame. A replacement
walker cannot use another shared upload slot while that charge lives,
including on the final admission attempt.

If rollback drops the last handle to a destination, the channel
watchdog continues checking any outstanding charge every three seconds.
At 45 seconds from dispatch it retires the affected sockets. Only the
transport can return the charge. Idle destinations drop immediately.
An early owner refusal with a zero receive window reproduced a stuck
slot through 52 seconds before this fix. The fixed path allowed a
replacement upload using the same budget after the next deadline check.

Each per-object data or verifier RPC uses the existing five-second
per-owner deadline. A bad identity, corrupt content, wrong committed
size, failed readback, timeout or exhausted admission fails the copy.
Within a joined pair, the worker waits for both outcomes and reports an
error in member order. A successful sibling can leave an immutable
copy on disk. On retry the worker rechecks all three replicas and writes
only those still absent.

Each source owner has one five-second deadline for its live inventory
page RPC and any retries. Only the explicit `UNAVAILABLE` response
`store busy` retries, on the same pinned owner at the same cursor.
There are at most 16 attempts total, with backoffs of 25 ms, 50 ms and
then 100 ms. The backoff holds no unary slot. The union advances only
after all three replies pass validation. This retry rule is specific
to live inventory.

The final action dependency audit keeps its original transfer reserve.
It paces each dependency for the logical bytes across its three
replicas, then polls for up to two seconds to take one transfer slot
while leaving at least one free. It fails if that reserve remains
unavailable. It holds the slot across three serial verifications of
the assigned replicas.

The authority publishes only after the copy and dependency audit
succeed. A copy failure before publication keeps the original layout
authoritative in both acknowledgement modes. Foreground two-ack
fallback and repair retirement follow the existing
[live-quorum rules](LIVE_GROWTH.md#expansion-with-two-acknowledgements).
The successful command's `writes` count covers copy writes whose
readbacks passed in that attempt. It does not count work from failed
attempts or report physical allocations.

Under sustained load, the one-time writer delay can recur on every
moving key. The two-second waits bound individual admission waits,
and the fallbacks can consume the last idle slot. Concurrent foreground
work can still exhaust capacity between a check and dispatch. A slow
owner can hold the shared transfer slot across several RPCs, and
sustained contention can abort the append during copy or final audit.
Measure foreground progress, refusals and tails alongside copy time.

## Verification and comparison

Run the focused Linux checks from the repository root.

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --bin forge-service \
  frontend::owner:: -- --include-ignored
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --bin forge-service \
  frontend::cluster::live::copy
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --bin forge-service \
  frontend::cluster::union::live_tests
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --test live_growth --test live_quorum
```

The focused fixtures check pacing arithmetic, foreground transfer
priority, upload admission, cancellation, corruption, timeout and exact
missing-copy counts on retry. The inventory fixtures check the exact
retryable status, owner and cursor, and the shared deadline. The ignored
`paired_fixed_peer_latency` fixture compares serial and paired
destination calls under a fixed loopback delay. It isolates destination
scheduling.

`3be108e` is the historical serial control. `e16939b` and the refreshed
`60e9799` keep the serial walker and share the live inventory retry rule. An
end-to-end comparison against that control measures the combined effect
of the candidate's pacing, writer delay, admission and destination
overlap. Use the same seed, placement, service flags and volume
conditions. The [persistent guest replay](GUEST_EXPANSION.md) provides
the foreground schedule and direct replica audit. Include fresh destinations,
a retry with already copied objects and a case with a stalled owner.
Repeat separately for three-ack and two-ack operation. Record time from
append submission to publication, foreground progress and p99 during
verified copy activity, refusals, repair convergence, and block and
network traffic. Keep the per-owner byte audit and generation checks as
acceptance criteria. The [wide replay](GROWTH_TRIALS.md#wide-three-pair-replay)
records all six completed runs and the earlier interrupted attempts.
Single-host results leave the
[production gates](PRODUCTION.md#evidence-required-before-release) open.
