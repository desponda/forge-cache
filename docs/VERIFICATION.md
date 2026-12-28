# Verification and benchmark protocol

## Pod-bound cycle owner startup

On Linux run
`cargo test --locked --manifest-path native/service/Cargo.toml --test cycle_owner`.
The Pod case exercises the existing typed loopback service, clean and
abrupt process restart, exact bytes after both reopens, and refusal
before readiness on a wrong UID, wrong pin, incomplete init or substituted
store. The in-place foreign-index case requires unchanged payload bytes.
The running service holds the root lock. This fixture uses private local
directories and synthetic UIDs.

The same suite runs `direct_owner_consumes_authorized_grant_and_reopens_same_media`.
It starts the trusted local owner with `--consume-authorized` after a separate
operator grant. Require invalid starts to leave the grant and media intact.
Hold the requested port to verify that bind failure leaves the committed
record available for an exact retry.
Require the running process to hold both directory locks and serve the exact
committed pin and bytes after a kill and restart with the same option.
The same option must refuse a Spent record with empty media or with a
foreign store in the original media directory.
These checks qualify local startup and restart. Kubernetes discovery and
enrollment require separate verification.

## Observe a prospective Cycle owner from both rolling edges

The Linux bin case `live_edge_contexts_and_admin_observe_one_prospective_cycle_owner`
uses two live loopback rolling listeners and the normal admin destination
check. Each checks the prospective owner's actual typed Cycle capabilities
and pinned empty, writable capacity before the roster changes. Exhaust
only A's unary budget, reject missing, replayed, mixed and stale evidence,
and require exact reads through the prior placement. After adoption,
require a write at the exact new pin and a read through the other unchanged
listener. The in-process observation checks do not exercise independent
network paths, Kubernetes identity, or remote authorization.

## Build through owner filesystem loss

Run the [five-volume guest procedure](../test/guest/disposable-owner/README.md)
with a fresh disposable Linux guest and a supervisor that can withdraw the
second guest filesystem. The runner first rejects two roots on one device,
a hidden file on the spare and a directory replaced at the same path.
It then checks three owner pins, two routers and three voters through an
abrupt owner stop, filesystem withdrawal, a new identity at the old port,
reconstruction and cold reopen.

Require twelve successful Bazel invocations with three local seeds and nine
remote hits. `explain --output` must link each seed and its first hit to
the exact action hash and size in the catalog. Compare the action and
receipt rows after publication,
after repair and after restart. The strict seed and its cross-router hit
must finish while the same replacement worker holds its claim. With no
spare, the two survivors must first publish the large output and keep the
expected repair tickets until a verified replacement can take over.

## Device operations per successful build

On Linux, run the [matched window](DEVICE_IO.md) and the
[five-volume capture](BAZEL_DEVICE_IO.md). The two fixture scripts only
need synthetic inputs. The full build rehearsal requires disposable
mounts. Reconcile each device's build and between-build intervals.
Reject a partial run and preserve any reported busy-time overrun.

```sh
bash test/guest/disposable-owner/build-boundary-test.sh
bash test/guest/disposable-owner/build-io-test.sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml --lib io_window
cargo test --locked --offline --manifest-path native/service/Cargo.toml --example build-io
cargo test --locked --offline --manifest-path native/service/Cargo.toml --test economics_pressure
```

## Public read pressure

Run the [paired replay](READ_PRESSURE.md#reproduce) and compare all
cells including refusals. Then exercise cancellation, saturated reads,
deadline handoff, uploads and retained response frames on Linux.

```sh
cd native/service
cargo test --locked --bin forge-service incoming::
cargo test --locked --test disposable_router --test disposable_edges \
  --test router_ram_backpressure --test transport_pressure --test disposable_integrity
```

## Mixed upload replay

Run the [mixed upload comparison](MIXED_UPLOADS.md) on separate fresh
volumes. Save the full attempts, per-method tails, guest block counters,
owner counters and cold reopen audit for both executable hashes.

## One-copy action lookup traffic

Run on a quiet, unprivileged Linux guest with loopback only. Use Bash
4.4 or newer and GNU coreutils. Supply a private scratch directory with
at least 128 MiB free and a readable loopback TX counter.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --test disposable_edge_verify --test disposable_edge_verify_cli --test disposable_edges \
  --test disposable_local_receipt --test disposable_local_proof --example quorum-probe
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --bin forge-service -- proof_rejects_a_ready_receipt verify_completion_tests
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
  --bin forge-service --example quorum-probe
bin=$PWD/native/service/target/release
bash test/disposable-cache/proof-cost.sh "$bin/forge-service" \
  "$bin/examples/quorum-probe" "$SCRATCH"
```

The [runner](../test/disposable-cache/proof-cost.sh) seeds 32 records
once. It keeps the same pinned owner, reopens the authority with each
router, checks a warmup request and measures `quorum-probe action-hit`
with a fresh client connection. Each sample requires all 32 exact action
results and zero client blob downloads. A separate direct read checks
all 96 original payloads and the same owner pin afterward. The fixture
also tests a missing dependency, an unavailable verifier, malformed
receipts and a reset after success headers. The service tests check the
forwarded timeout and pause the clock while a proof is pending. When the
timer and the reply are both ready, neither a hit nor a miss may survive
the deadline.

Two fresh Linux ARM64 guests on one machine ran `639be7be`. The four
windows in each row ran left to right. Values are aggregate loopback
transmit bytes from `/sys/class/net/lo/statistics/tx_bytes`.

| Guest | Default | Owner proof | Owner proof | Default |
| --- | ---: | ---: | ---: | ---: |
| 1 | 5,570,817 | 58,772 | 58,772 | 5,570,609 |
| 2 | 5,570,713 | 58,772 | 58,772 | 5,570,557 |

A fresh run at `18fc24bd` with the forwarded deadline measured 5,569,613,
58,875, 58,868 and 5,569,686 bytes in the same order. All 32 lookups in
each window verified, with no client blob downloads during the samples.

This corpus transferred about 99% fewer bytes during lookup. The counter
includes connections, framing, acknowledgements and other loopback traffic.
The result excludes subsequent artifact downloads. It says nothing about
the bytes read on disk, CPU cost, network latency or build speed. See the
[owner-first rollout](DISPOSABLE_CACHE.md#avoid-fetching-outputs-twice-on-a-hit)
for setup and rollback.

The fixed-layout tests run two edges against the same action and CAS
shards. Compare the default file read with the opt-in proof on a real
owner. Check download bytes and stop one owner. Only affected hits should
miss. The growth test checks old and new placements with the verifier on
each owner. Require an error on corrupt data or a verifier mismatch.
The traffic table covers the local authority only.

## One-copy CAS turnover

Run as a regular Linux user with Bash 4.4+, standalone Bazel 7.6.1,
1 GiB of free scratch and four unused loopback ports starting at 19000.
Use the same release build for all four processes.

```sh
cargo test --locked --manifest-path native/service/Cargo.toml --lib store::disposable tracked_eviction::
cargo test --locked --manifest-path native/service/Cargo.toml --test disposable_edges cas_window:: -- --test-threads=1
cargo build --release --locked --manifest-path native/service/Cargo.toml --bin forge-service
scratch=$(mktemp -d)
bash test/disposable-cache/cas-turnover.sh \
  "$PWD/native/service/target/release/forge-service" /absolute/path/to/bazel "$scratch"
```

The [trial](../test/disposable-cache/cas-turnover.sh) uses a 1 MiB CAS
with two object slots and 16 manifest parts, two action shards and one
edge. It verifies three 393,216-byte outputs immediately after upload,
checks both older revisions without uploads, then restarts every process
with the same store identities. Inspect `builds.tsv`, `evicted-variant`
and the per-build logs in the reported directory. Expect
`FORGE_DISPOSABLE_CAS_TURNOVER_PASS` only after all children stop.

After restart, require the newest revision to hit and at least one older
revision to run locally with exact output. Victim order can vary with
Bazel's metadata uploads. A separate Linux test forces a short append after
731 bytes, checks raw segment contents and requires recovery and retry
without evicting another object. These checks establish neither a hit
rate nor a device cost advantage.

The `both_ends_` store tests fill a 640 KiB segment. A shared 256 KiB
chunk must stay in place while one eviction releases a 256 KiB gap
before it and 128 KiB at the end. Refill those regions together and in
two separate calls. Check exact bytes, references and quota usage
before and after strict reopen. No other manifest may be retired.

A matched pair of tests uses identical bytes before retirement. At
two slots the old prefix is already dead, so the entire upload fits
without appending. At three slots the prefix remains live. Require
the first block to remain unchanged and only the final 128 KiB to append.

The small-object case writes 64 distinct 127-byte blobs to two slots
in an 8 KiB segment. A 4 KiB upload must reuse the dead prefix before
restart and leave the surviving blob intact. The tracked-eviction test
compares 19,683 extent patterns against a bitmap of free half-blocks.
The fixed-edge fixture queries the owner's capacity before starting action
services.

## Rolling one-copy CAS turnover

On Linux, the focused store tests verify tail and aligned-gap refill at
the same tiny quota across both insertion orders and all initial popularity
states. They also check that a fragmented layout without an eligible victim
refuses the upload and preserves its residents.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --lib singleton_pressure
```

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test disposable_edges rolling_turnover
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service disposable_owner_requires_its_typed_pin
```

The Linux fixture starts two enrolled edges and two separate action shards.
Its 4 KiB and 8 KiB owners have one or two slots. It refuses an ordinary
or large successor and an ordinary process substituted at activation.
After replacing the failed owner, it appends twice with the edges live,
checks exact bytes at the original, intermediate and current homes, and
refills an intermediate owner without extending its segment. The
removed output's action misses on both edges. A second loss and
replacement preserve the surviving actions and restore the affected
one after refill. A cold reopen verifies pins, roster, exact bytes and
misses. This loopback trial leaves long-running pressure and I/O cost
unmeasured.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test disposable_edges rolling_scale::typed::
```

The wide cases enroll eight real owners of each dedicated profile, then
append a ninth turnover owner with both edges serving on their original
addresses. Check that a wrong pin prevents layout publication and that
a wrong profile at the intended port prevents activation. Verify compact
receipts, both eligible homes, an absent digest and exact action
dependencies after strict reopen. These cases use loopback only.

## Rolling CAS and action turnover together

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test disposable_edges rolling_turnover_under_combined_pressure
```

On Linux the fixture keeps two enrolled edges serving while a third
one-block CAS owner joins after 33 distinct uploads. It publishes 33
more outputs and action records across the same endpoints. Alternating
ByteStream and singleton batch updates complete 66 writes and 64 total
replacements. Each churn owner takes 33 writes at a 4 KiB limit.
One shard keeps a hot record and at most one other record under a 4 KiB
encoded limit. The other keeps a witness whose payload is evicted.
The trace offers more than eight times the encoded action byte limit. It checks metadata-only and
CAS-only misses, failed publication with a missing dependency, refusal
of an oversized action update, and restart refusal below existing usage.
Cold reopening both edges and all stores preserves the exact survivors.
Reuploading the witness restores its hit without republishing the action.

The capacity report is reconciled against one 4 KiB payload per active
owner and sampled file allocation. Index overhead, filesystem allocation,
logical bytes and durable write traffic are different quantities.
This trial measures neither flushed device writes nor client retry cost.

## Mixed-size one-copy turnover

Run these from the repository root on Linux:

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --lib store::large_put::cycle:: -- --test-threads=2 --nocapture

cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test cycle_owner -- --test-threads=1

cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service verify_completion_tests -- --test-threads=1 --nocapture

cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test disposable_edges -- --exact large_rolling::cycle::mixed_turnover \
  --test-threads=1 --nocapture

cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test disposable_edges -- --ignored --exact large_rolling::cycle::mixed_turnover_max \
  --test-threads=1 --nocapture
```

The default harness runs the 16 MiB + 1 byte case with a Pod-bound cycle
owner in the appended slot. It checks an acknowledged upload directly at
that owner and through the live edges. After killing and reaping the owner,
it rejects strict startup with a changed UID or a blank store. The action
that depends on the unavailable slot misses while the earlier action stays
readable. Strict same-UID reopen restores exact output and the existing
action result before the cold fleet check. The fixture uses synthetic UIDs
and loopback processes. Kubernetes discovery, a Deployment scale event and
client re-execution still need separate evidence.

In Linux CI,
`tests-3` also runs the opt-in 128 MiB case in a separate invocation
after its default targets. Require one named passing result for
`large_rolling::cycle::mixed_turnover_max`. A successful process exit
with zero matching cases fails the job. The current fixture injects a lost
successful leader prepare reply before the companion saves either prepared
receipt. It checks the leader’s durable prepared head and the unchanged
follower, then resumes the same operation. This is a simulated controller
interruption over real local roots. Independent-host qualification remains open.

In one ARM64 Linux guest at `f37b7237`, all four Verify protocol tests
passed. The ordinary 16 MiB + 1 byte and opt-in 128 MiB mixed scenarios
also passed. An earlier run stopped at layout creation because the
fixture used a filename outside the layout namespace. After that was
corrected, `0953f252` failed with `DATA_LOSS` on a verified lookup
after turnover. Source inspection and the Verify regression show that
the old refusal parser misclassified a clean opening absence with a valid
cycle pin echo. The failure log did not capture the response on the wire.
The passing protocol tests cover opening misses, invalid pin evidence,
late misses and the shared deadline.

Both mixed scenarios use two edges, two action shards and two initial
CAS owners. They check an ordinary quota refusal without retirement,
subsequent small-batch retirement of the large output and its sidecar,
stale action misses, permanent owner loss, typed replacement, refill,
one addition on the original edge connections and strict reopen. They
also check that substituting an ordinary large owner at the prepared
address blocks activation without advancing the head. Pinned direct
reads distinguish the earlier and newly placed objects after growth.

The mixed cases also exercise the `rolling-expand` companion. Preview
leaves the operation directory absent. An ordinary large owner with its
valid pin cannot prepare a cycle append. After a lost prepare response,
a wrong owner at the prepared address blocks resume. A lost activation
response leaves the leader active and follower prepared. The leader
writes to the new home, and the prepared follower reads those bytes
before and after restarting on its original endpoint. Resume must
activate that same, now populated candidate and verify both roots.
Repeat resume and the full cold reopen check use the saved receipts.

A follow-up Linux run passed 20 cycle storage tests, four Verify tests,
three cases in the owner target (two behavior checks and a fixture
self-test) and both mixed scenarios. Before the error-handling
fix, the injected post-retirement replay fault returned StorageFull,
the same classification as a quota refusal. With the fix, the owner
retains the cause inside a hard error, rejects further access, signals
shutdown once and reopens with the expected inventory and bytes.

The 128 MiB result measures a logical synthetic payload with largely
repeated bytes. These runs did not measure physical disk use under that
payload, independent hosts or cost per successful Bazel build. Keep
[post-retirement ENOSPC](DISPOSABLE_CYCLE.md#filesystem-exhaustion-remains-a-separate-gate)
as a separate recovery gate.

## One-copy outage

Use an isolated Linux account with writable temporary storage and free
loopback ports. From the repository root with locked dependencies cached,
run the Rust checks and the [Bazel trial](../test/disposable-cache/README.md).

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service disposable::
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test disposable_actions --test disposable_integrity --test disposable_router \
  --test disposable_capacity --test disposable_enrollment \
  --test disposable_ready --test disposable_replace --test disposable_replace_cli \
  --test disposable_replace_path
bash test/disposable-cache/test.sh
bash test/disposable-cache/test-start.sh
```

The failure cases include incomplete enrollment, a valid foreign roster,
a new identity at an old port, lost dependencies and truncated replies.
The Bazel 7.6.1 trial uses separate output bases for cold and warm builds,
two read-only outage builds, one combined build with uploads and a warm
build after strict reopen. The combined build must succeed with one
local action and one remote hit. Accept upload warnings only for the
stopped slot and require the failed output digest. Check all four
materialized outputs by length and hash.

The [replacement procedure](DISPOSABLE_CACHE.md#replace-a-lost-owner)
has separate tests for two consecutive owner changes, interrupted prepares
and renames, generation and pin rollback, incomplete observations and a
write-fenced segment. A held candidate reply lets the path test move the
authority and substitute a second directory. Require refusal with no
change to the substitute and strict reopen of the original. The process
test keeps the action index, restores only the missing CAS data, and
requires the old action to hit after a cold restart. Synthetic on-disk
states do not simulate drive power loss.

In a local Linux guest the five-build `--replace` trial passed with
Bazel 7.6.1 and four owners. Cold and warm builds returned zero and two
remote hits. Slot 0 was replaced with an empty directory on the same
guest filesystem. With uploads off the affected action ran locally.
With uploads on the combined build executed one action locally and
reused one. Both hit after restarting the launcher with `--resume`.
This checks process recovery on one host. Loss of a physical device
and replacement across hosts remain unqualified.

## One-copy RAM reads

Run the [fixed router and edge comparison](DISPOSABLE_RAM.md#paired-hot-read-trial)
with two independent stores. Retain all cells and verify owner counters
separately during warm-up and measurement.

Exercise verified full, range and batch reads before and after stopping
the owner. Check that the other edge starts cold, a digest at the wrong
size misses, duplicate batch positions count once for second-hit admission,
and incomplete replies never become resident. Cancel the first reader of
a shared fetch and retain a response slice after dropping the stream.
After expansion, fill from the previous owner and repeat after losing it.
Hold a miss from the original owner across activation. A new read after
an acknowledged upload must get the added owner's bytes, even while the
old miss remains pending. Only coalesce requests with the same ordered
list of eligible owners. On a large edge, verify a small object and require
a miss on a file larger than 16 MiB even with a 32 MiB RAM budget.

```sh
cd native/service
cargo test --locked --offline --bin forge-service -- disposable::
cargo test --locked --offline --test disposable_router --test disposable_edges -- hot_reads hot_owner_loss hot_growth hot_large hot_phase
```

## Download after a hit

The following commands use an isolated unprivileged Linux account,
writable executable scratch and a standalone Bazel 7.6.1 binary.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service disposable::
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test disposable_handoff --test disposable_handoff_limits
FORGE_TEST_BAZEL=/absolute/path/to/bazel \
  cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test disposable_bazel_deferred --test disposable_deferred \
  -- --ignored --nocapture --test-threads=1
```

In a Linux ARM64 guest, Bazel seeded the output and then used a fresh
output base with uploads disabled. A relay observed the expected remote
action hit through its successful trailers and held the exact download.
The trial killed and reaped the sole owner, required a fresh connection
refusal and released the read. Bazel recorded a remote hit and produced
the expected 8,215 bytes. A fresh default-off router returned
`NOT_FOUND` during that same outage.

The second test uses a fixed edge, two action shards and a noncacheable
consumer of an 8,192-byte intermediate. The consumer waits until the
hit has been observed and the only payload owner has stopped. A fresh
connection to the same edge must deliver the exact file. With the window
off, the edge reported the file missing. Bazel 7.6.1 exited 39 naming
that digest. With the window enabled, the consumer completed using the
remote hit. The test also accepts a verified local rebuild in the control
run. Repeat under load on the intended machines. The five-second window
starts at publication, before the client sees the hit.

Wire tests separately cover ranges, mixed batches, unavailable outputs,
fresh lookup during an outage, expiry and admission limits. Unit tests
exercise held slices, partial and duplicate reservations and cancellation.
Run `cargo test --locked --offline --manifest-path native/service/Cargo.toml --test disposable_edges handoff::`
to check an old-only payload after live expansion. Stop its only owner
after the lookup. A fresh connection to the same process can still
read the file. Another edge misses and a new action lookup misses.
The default profile has no download guarantee after a hit.
The same filter includes a combined-cache arm that checks eligible whole
reads after owner loss. Fresh action proofs must still miss. The unit
tests check independent pressure and held sidecar slices. The
`disposable_edges rolling_hot` filter checks that both features together
still require a fresh copy at the replacement pin for a new action hit.

## Grow live disposable edges

On Linux, use local scratch with file locking and loopback. Exercise
the [operator procedure](DISPOSABLE_GROWTH.md) and the focused checks.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service disposable::
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test disposable_edges -- --test-threads=1
```

Require a two-edge 1-to-3 owner change with no listener restart. Compare
moved buckets against the independent placement oracle. Verify both old
and new payloads directly, repeat after cold reopen, and check partial
reads and upload status. A moved key can consult the other placement
after absence. A corrupt primary must fail even with a healthy alternate.
Confirm that a held directory lock blocks activation, that a changed
candidate identity fails the second probe and that truncated state
prevents cold reopen. This local test does not measure throughput or
coordination across hosts.

Run the [Bazel drill](../test/disposable-cache/live-growth.sh) as an
unprivileged Linux user with Bazel 7.6.1, six free loopback ports starting
at 19000, and a service binary built from the same checkout.

```sh
scratch=$(mktemp -d)
bash test/disposable-cache/live-growth.sh \
  "$PWD/native/service/target/release/forge-service" "$(command -v bazel)" "$scratch"
```

A Linux guest with two edges and two action shards started with one CAS
store. Builds with uploads disabled reused both actions before, during
and after adding a second store. The new store stayed empty until an edit.
The edit reused one action and ran one. A fresh output base on the other
edge then hit twice. After the original CAS process stopped, that edge
retrieved both edited files from the new store in a one-action build.
This checks placement of the edit. Old-only data still needs its owner.

For independent control directories use the [seven-guest rehearsal](../test/guest/disposable/README.md#optional-seven-guest-fleet-growth).
Require identical membership on both edges, refusal of duplicate receipts
while one edge is still on the base, reads through mixed placements,
direct owner checks and a cold reopen with the same pins. Preserve both
console directories on failure. These guests share one physical machine.

In the seven-guest trial the third CAS store received 21,845 of the
65,536 routing buckets. With one frontend active and one still prepared,
both returned the newly published action. All three referenced blobs
(192,641 bytes total) were checked at the new owner. After both
frontends activated, each returned all five actions. A second boot
reopened the same seven disks and repeated all ten lookups and the
direct owner checks. This measured functional behavior with synthetic
requests. It did not measure throughput or loss of a control disk.

### Desired roster reconciliation

The existing wide operator fixture exercises `rolling-expand reconcile`
from its compact predecessor. It checks recovery after lost prepare and
activate replies, refusal of a different desired roster for the same
journal, a journal-free equal-roster result and shrink refusal. Both
client endpoints and acknowledged bytes are checked during adoption.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --test disposable_edges expandcli::rolling_expand_cli_crosses_eight_and_resumes_from_compact_predecessor
```

### Desired roster convergence

Normal Linux verification runs the process-free journal scan regression
in `disposable_edges`. It covers the full child and staging limits,
continued validation at the cap, and malformed or discontinuous entries.
Linux CI then runs the ignored convergence case serially in `tests-3`,
after its default suite and the mixed-turnover maximum case. That run
requires one exact named pass within a 330-second watchdog and the
existing job deadline. It qualifies the hosted Linux configuration.
The separate ARM64 guest trial checks its own artifact and cleanup gates.

After convergence, the same shard runs the isolated 8→9 Cycle route
witness. It requires one exact named pass within the existing job
deadline. The external watchdog sends TERM at 180 seconds and KILL
after a 15-second grace period. The fixture checks real typed capacity,
a refused wrong physical store at a reused alias, and same-media
restart under the original grant. Two edges read exact bytes through
the local routes. The API observations are fixture data and the
processes share one IPv4 loopback namespace.

```sh
timeout --kill-after=15s 180s cargo test --locked --offline \
  --manifest-path native/service/Cargo.toml --test disposable_edges -- \
  --ignored --exact expandcli::cycle_witness::typed_cycle_route_witness_checks_live_media_and_restore --test-threads=1
```

Run the wide process fixture in isolation in a Linux guest. Its two
serial runs each use nineteen standard owners, two action stores and
two frontends on IPv4 loopback. The harness invokes the companion entry
point with fault callbacks and launches the real service CLI for root
operations. Build first, then impose an external watchdog on the test
run. Keep its output and check for leftover fixture processes before
reusing the guest. The watchdog is separate from the companion's
service-call deadline and from individual CLI subprocess deadlines.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --test disposable_edges --no-run
timeout --kill-after=15s 12m cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --test disposable_edges -- \
  --ignored --exact expandcli::rolling_expand_cli_converges_eight_to_nineteen_with_retry --test-threads=1
cargo run --offline --locked --manifest-path native/Cargo.toml --no-default-features \
  --example repo-checks
```

The disposable growth forecast unit controls check the modeled
8 → 16 → 19 and 8 → 11 → 19 bucket counts, mixed views, bounded
widths, and refusal of split, stale, partial and duplicate root sets.
Those counts quantify routing eligibility, independent of the process
fixture's exact bytes and action results. The disposable edge CLI suite also
checks both schedules through two bound control roots and verifies that a
stale head fails with empty stdout and unchanged placement metadata.

The fixture exercises fresh `converge --check-tail` with a different
store at the nineteenth candidate's port. An incorrect pin and then
the live pin after an acknowledged write both refuse before a root
change or parent journal. Both live edges still return the existing
payload and action result. Reopening the intended store lets the
original flagged command complete. A flagged retry of the interrupted
arm recovers the first checkpoint with a populated candidate, and a
completed retry preserves the saved evidence. The service unit test
checks pre-probe refusal and local epoch drift after a successful probe.
A live write-fence and drift on a different root during the final probe
remain separate verification cases.

The same fixture exercises `converge-status` before the journal exists,
after an interrupted prepare, with all sixteen active before the first
checkpoint with partial and full saved verification, at the staging
cap, during split activation, and at nineteen. It also checks an
unchanged roster without a journal.
It compares journal and control-root paths and bytes around each
successful query and checks refusal for stale heads, missing roots in
the invocation, damaged checkpoints and conflicting saved predecessor
receipts.

The interrupted run pauses inside the existing post-activation hook
after the lower root is active and the other remains prepared at both
widths. While the operator is paused, both unchanged client addresses
serve concurrent foreground writes and a read. The all-bucket test
oracle predicts the old and new write owners independently of the
service. A generation-zero key moved in both appends is deliberately
outside the final two-location route. The fixture expects a CAS and
ActionCache miss while still proving its original bytes on the old
pinned disk. A separate historical action must return its exact result.

At the second split, stop and reap the last candidate and confirm
connection refusal. A write directed to it must return Unavailable.
The affected action and blob must miss on both edges while the
unaffected action still hits. Reopen the same owner on the same port and
check the refused upload is absent on both eligible owners. After
convergence, cold-reopen the distinct writing stores one at a time
under their original pins. Read the complete exact bytes of all eight
acknowledged keys directly from their predicted writing stores. Cold
reopen both unchanged frontend addresses and require exact bytes for
every eligible key, the expected historical misses and exact action
results. Neither the loss probe nor the cold reopen increases the
number of concurrent processes. Reserve the two edge restart endpoints
outside the Linux ephemeral range after all 21 owner/listener
reservations have been released. These scheduled foreground samples
exercise a real interrupted operation and do not measure throughput.

Require a direct 8 → 16 → 19 append chain and a second run through
the test-only enrollment controller. Its in-process provider projects
synthetic typed Deployment, ReplicaSet and Pod responses with shuffled
list order and advancing list resource versions. The fixture supplies
route proofs separately from Kubernetes eligibility. Pending, surplus
and terminating owners, mismatched route pins, a changed Deployment UID
and a substituted incumbent must leave the durable state intact. For a
fresh append, require the same bounded whole-tail service check before
the executor publishes its pending mapping. A refused destination must
leave the existing mapping bytes, operation path and control roots
unchanged. A matching pending append resumes without checking already-used
destinations for emptiness. Reopen the enrollment executor after dropped
replies and refuse a stale observation or substituted UID without changing
either root. Exercise a lost leader prepare reply, an interruption before
the first checkpoint, and a lost activation reply on the final step.
With both roots active at nineteen but the final checkpoint absent,
require one checkpoint-only retry and a separate fresh exact two-root
observation before recording promotion. Check refusal of a
competing writer in the same directory, changed desired roster,
premature child, wrong physical pin, altered checkpoint seal and a
missing verification receipt. At the staging cap, an existing child
can recover and a new child is refused until an unpublished stage is
archived. Verify a completed replay at the cap leaves root records
and child evidence unchanged. Require exact retry, a journal-free
equal-roster result, stable frontend addresses, acknowledged writes
to each new tranche with direct standard-pin owner readbacks and
refusal of the turnover header on those same owners. Require payload and
action reads before and after reopening the frontends. Fault
callbacks qualify reply handling at these cuts. Process death,
power loss, Kubernetes discovery, ephemeral disk loss and
independent hosts require separate evidence.

The [rolling owner survey](OWNER_ROTATION.md#count-verified-owners-after-growth)
uses the same 19-owner convergence fixture above. Require full observation
across both roots, then stop the final owner and check the partial counts.
Run the parser, work-budget and intersection tests separately:

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --example rolling-expand owner_count
```

## Wide rolling placement

The wide activation tests compare every promoted writer and fallback with
full replay. They hold the old prepared table across a durable activation
and verify its original routes. The watcher test also checks unchanged
polls, cold replay, and refusal of a repeated adoption.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service wide_activation_retains_prepared_view_and_refuses_repeated_adoption
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service rolling_scale_quota_order_and_recent_distinct_writer
```

On Linux, compare every bucket in both phases at selected widths through
1,024 against the [independent model](../native/service/tests/disposable_edges/rolling_scale/model.rs).
Run the two opt-in process cases separately from the default suite. Each
uses eleven loopback stores, two action stores and two frontends.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --bin forge-service disposable::growth
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --test disposable_edges rolling_scale::rolling_scale_ -- --ignored --test-threads=2
```

The process cases grow 2 → 8 → 9 → 11 and hold action proofs across the
first wide prepare. Require a miss and refusal of publication when an
unchanged pin loses eligibility. Verify a two-owner cold miss without a
probe to a skipped width, rejoin a prepared frontend, reopen both roots
and all owner stores, inspect pins with CAS stopped, check inventory and
replace slot 10. Hold real successful stream and batch replies until the
slot changes. Check the prior bytes directly, refuse stale acknowledgements
and preserve the unaffected batch result. See the [operator limits](OWNER_ROTATION.md#add-capacity).
Both profiles passed at 11 stores on one ARM64 Linux guest. The
large case included a 16 MiB + 2 byte upload. The delayed write
acknowledgements used small files in both cases. The placement model
reaches 1,024 slots without qualifying that many processes or hosts.

## Successive online additions

The [rolling trial](TRY_ROLLING.md) ran 15 Bazel 7.6.1 builds on one
ARM64 Linux guest. It replaced the lost slot and added two stores in
separate activations. Both frontends served the original actions after
each addition. A new action first cached at three stores hit through the
opposite frontend. With four stores, all owners and both frontends were
restarted. Each frontend returned three remote hits in two builds with
uploads off. The trial checks file bytes and execution counts. It does
not measure request latency during adoption or prove multi-host recovery.

From the checkout on Linux, run the independent protocol and allocation
checks using the standard service toolchain.

```sh
cargo test --locked --manifest-path native/service/Cargo.toml \
  --test disposable_edges rolling_
cargo test --locked --manifest-path native/service/Cargo.toml \
  --bin forge-service frontend::cluster::disposable::
cargo test --locked --manifest-path native/service/Cargo.toml \
  --test disposable_edges rolling_fleet_reaches_eight_and_reopens_every_cohort -- --ignored
```

Two active frontends in an ARM64 Linux guest expanded the same one-copy
fleet from one to two, then four, then five storage processes. The
[fixture](../native/service/tests/disposable_edges/rolling_expand.rs)
selects digests that move at every step. It verifies old and new bytes
during staggered adoption, holds a read across activation, replaces the
first added slot and checks surviving results after reopening both
frontends. The action that lost its sole historical copy returned a miss
before and after reopen. Refilling CAS at the current destination made
the original action record usable again. An independent test reopens a prepared second addition,
rejects stale proposals and refuses a nonempty candidate and a ninth
slot. The first implementation rejected the second prepare.

The opt-in eight-owner test passed in 8.70 seconds in one ARM64 Linux
guest. Two active frontends served eight tiny CAS cohorts, one written at
each width from one through eight. A ninth addition returned a refusal and
kept both exact active receipts. After strict reopen of all eight owners and
both frontends, every cohort had its original bytes on exactly its original
owner. The busiest witness moved through slots 0, 1, 3 and 7 in the route
table. The test uses an independent placement oracle and covers CAS only.
The runtime is the fixture duration, with no latency or throughput target.

The [placement test](../native/service/src/frontend/cluster/disposable/growth/path_cost.rs)
checks probe order over all 65,536 buckets against published placements.
The [operating procedure](OWNER_ROTATION.md#add-capacity) describes
the one-way transition to v2. This covers process failure on one host.
Measure the extra probes under mixed load before extrapolating.

## Replace a live one-copy slot

For the [fenced local replacement companion](OWNER_ROTATION.md#replace-one-fenced-owner-from-one-admin-host),
run the Linux example tests with
`cargo test --locked --offline --manifest-path native/service/Cargo.toml --example rolling-expand rotate::tests`.
These cases check full-width roster preservation, conflicting identities,
and recovery classification after lost prepare or activation replies.
The separate Linux process fixture exercises the stopped owner, unaltered
action results on the surviving slot, a miss on the lost slot, and
strict cold reopen and journal replay after replacement. Run
`cargo test --locked --offline --manifest-path native/service/Cargo.toml --test disposable_edges rolling_loss::`.

The fenced rotation reattachment fixture in the rolling-loss suite keeps the
same enrollment directory through 2 → 3 → 3 → 4. It checks split-root refusal,
the completed rotation journal, the operator grant, stale evidence, a
publication cut and replay, and retired identity exclusion before append.
Surviving actions remain readable and the lost action hits only after its
original digest is refilled. This loopback fixture supplies local identity
custody. Kubernetes lifecycle, remote operator authentication and remote
routing require separate verification.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test disposable_edges -- --exact \
  rolling_loss::adopt::fenced_rotation_reattaches_original_executor_and_appends
```

Use [the one-command trial](TRY_ROLLING.md) to exercise the replacement
from Bazel. To check live reads, use the [traffic fixture](../test/disposable-cache/README.md#rolling-replacement-with-foreground-traffic).
Two ARM64 guest runs, one with uploads enabled and one with uploads
disabled during the outage, each completed 124 exact probes. Each
frontend completed at least 11 probes inside each of the two measured
Bazel processes. The original fixture also recorded 128 and 132 probes
before the verifier required all four timing boundaries. Missing or
reordered boundaries now fail the check. Both frontends served the
surviving action during staggered activation. For measured writes, use
[the separate disk trial](TRY_ROLLING.md#measure-outage-and-refill).

Run the [rolling procedure](OWNER_ROTATION.md) on Linux with a service
built from this checkout, Bazel 7.6.1 on the path, and nine free loopback
ports from 19000. The tests use disposable data. Keep their evidence
directories separate.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test disposable_edges -- --test-threads=1
service="$PWD/native/service/target/release/forge-service"
bash test/disposable-cache/rolling.sh "$service" "$(command -v bazel)" "$(mktemp -d)"
bash test/disposable-cache/rolling.sh --with-uploads "$service" "$(command -v bazel)" "$(mktemp -d)"
```

Require both roots to agree after repeated replacements before and after
an append. Pause one listener and verify that confirmation waits. Refuse
conflicting successors, recovery from the wrong predecessor, malformed
reports and a nonempty replacement. Exercise losing the selected disk
itself. Hold a lookup and an action update between Tree and file checks.
Neither may use a proof retired during the wait. Four incomplete streams
to a prepared slot must release capacity for unrelated reads and writes.

In an ARM64 Linux guest, both actions hit before loss. With uploads off,
the healthy target hit and the other executed locally. With uploads on,
a separate run killed the CAS process. The combined build had one remote
hit, one local execution and a warning for the missing slot. After the
blank disk took over, one local execution refilled it. Both actions hit
on the other running frontend and on each reopened frontend. Each phase
used a new Bazel output base with no remote retries. Check the output
count, size, digest and execution log at every step.

The [guest trial](../test/guest/disposable/README.md#replace-a-lost-cas-guest)
uses a separate Linux kernel and ext4 image per service. Two runs exercised
different proposal leaders. Each frontend first served all four actions
after a cold boot. Stopping the first CAS guest produced exactly two hits
and two misses per frontend. Two uploads restored the missing records.
All eight edge lookups hit. The new owner returned 316,195 bytes directly.

A separate repeat cold-booted the six surviving guests once more. The
retired disk remained disconnected. Without seeding, the two edges served
eight hits. Direct pinned reads accounted for 656,973 bytes across twelve
blobs. The opposite disk reported each of those twelve blobs absent.
An earlier version of the verifier incorrectly expected payload bytes
on a miss. Its independent positive control failed. The corrected checks
require zero bytes on misses and also reject an absent third boot.

These guests share a host. The tests do not establish a recovery time
objective, protection during a client download or recovery of a control disk.

## One-copy action shards

Use a fresh scratch directory owned by an unprivileged Linux user.
Reserve six free loopback ports starting at 19000. Use a standard Cargo
target layout, or substitute the absolute paths of both built binaries.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test disposable_edges --test disposable_bind --test disposable_roles \
  --test disposable_edge_capacity \
  --test disposable_record_completion --test disposable_proof_isolation \
  --test disposable_shared_outputs
cargo build --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service --example quorum-probe
bin="$PWD/native/service/target/debug"
bash test/disposable-cache/action-shards.sh \
  "$bin/forge-service" "$bin/examples/quorum-probe" "$(mktemp -d)"
```

Query `disposable-edge-capacity` with both edges serving. Require a pinned
sample from each CAS owner and no connections to action stores. A wrong
identity or offline CAS owner leaves the report incomplete and aggregate
totals unknown. The strict option must still print a partial report before
returning failure. With a cold edge and a missing Tree, require a miss
for healthy surviving leaves and `DATA_LOSS` for a damaged saved leaf.
Restore the exact bytes and confirm the action returns without a new update.

The single-router shared-output test checks twelve action results, one
8 KiB blob and a cold reopening. Both pinned owners together must still
report one object and one committed part after retries.

Require exact results across both edges for every combination of two
action and two payload slots. Drop an action store, then a payload store.
Check only the affected actions miss. Require identical bytes after strict
reopen. The process trial reconnects edges to isolate opening failures.
Separate fixtures withhold a dependency during a concurrent update,
exercise directory proofs and reject malformed or incomplete record
replies, including an applied write with a lost acknowledgement. Keep
[layout limits](DISPOSABLE_CACHE.md#independent-action-shards) in view.

For an expected miss both trials use `quorum-probe action-miss`. It
checks only `GetActionResult`. A later `NOT_FOUND` during dependency
verification cannot substitute for an action miss.

The [six-guest trial](../test/guest/disposable/README.md) keeps both
edges running across a hard stop of action shard zero. On one physical
host, two runs with the direct action probe passed full cold readback
and returned four affected misses across both edges. The trial closes
both relays before the degraded checks. It does not qualify a slow or partitioned host. Replay the
transcript controls without a hypervisor from the repository root.

```sh
sh test/guest/disposable/tests/portable.sh
```

Linux CI requires this command in `guest-tools`. It runs the portable
transcript controls and the standalone Rust refusal parser tests.
The [nine-guest Bazel rehearsal](../test/guest/disposable/bazel/README.md#grow-through-two-live-appends)
uses the separate signed Apple Silicon host tool for the full trial and
offline replay.

On 27 December 2026, nine guests on one physical host completed four
boots using service `097dd017a5ca100d30e838b0bb2ef856f0d26d79` and
Bazel 7.6.1. The tested `test/guest/disposable/bazel` tree is
`2f6afb778b95006b0a330e55b7d47a0ec151407b` (`git rev-parse HEAD:test/guest/disposable/bazel`).
The retained preboot manifest pinned the staged host tool, guest scripts,
service and Bazel binaries, kernel, initrd and root filesystem.

All 18 builds succeeded, with 25 remote action hits and five local
executions. The CAS roster expanded from two to three to four owners,
then reopened on the same disks. During the outage pair, Bazel executed
the affected action locally and hit the healthy action through each edge.
Each edge returned `UNAVAILABLE` with `owner unavailable` for two
ByteStream writes to the stopped slot, verified by exact digest and size.
The host stopped the owner between build batches. The trial covers one
physical host and gives no interrupted-RPC or throughput result.

## Action turnover under pressure

Run on Linux with the locked dependencies available offline.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml --lib store::action_pressure
cargo test --locked --offline --manifest-path native/service/Cargo.toml --bin forge-service action_turnover
cargo test --locked --offline --manifest-path native/service/Cargo.toml --test disposable_edges action_turnover::
```

The storage test also starts a 4 KiB window with one fetched 2 KiB row
and sixteen cold 64-byte rows. Inserting 2,049 bytes requires one byte
more than the cold rows can release. Only the large row should retire.
Check inventory totals and exact records again after reopen.

Write A and B to the same two-record shard. Fetch A over the other
edge, publish C, and require B to miss through both edges. Verify the
same results after cold reopen, including after a refused startup
below current usage. Compare both payload segments byte for byte.

The storage checks include a 16-victim transaction, refusal of a
17-victim admission, corruption of a later victim, and a failed sync
before or after writing the new revision. Reopen must recover a complete
old or new set. A separate run made 4,096 verified reads and 64 duplicate
writes without a write or sync at the redb backend. An admission that
retired a row advanced both counters. These are index calls. Use a
dedicated disk to measure device I/O.

Run the end-to-end pressure trial on an isolated Linux machine as an
unprivileged user with Bash 4.4+, a standalone Bazel 7.6.1 binary and at
least 1 GiB free. Supply absolute paths. Keep ports 19000–19005 free.

```sh
scratch=$(mktemp -d)
bash test/disposable-cache/action-turnover.sh "$FORGE" "$BAZEL" "$scratch"
```

The trial uses two edges, two ordinary CAS owners and two action shards
limited to one record each. Each of three edits seeds a distinct action
and hits through the other edge. Derive the survivors from the recorded
action digests and the last insertion on each shard. With uploads off,
build all three again, stop all six processes, reopen and repeat. Require the first revision to rebuild locally and the
other two to hit both before and after reopen. Compare the CAS segment
hashes throughout these last six builds.
This checks content and placement. It cannot detect same-byte rewrites.
Keep the run directory with its `builds.tsv` and execution logs.

## One-copy large outputs

Run on Linux as an unprivileged user with standalone Bazel 7.6.1. Use
six free loopback ports starting at 19000. Set `EXT4_ROOT` to the absolute
path of a writable ext4 directory with at least 2 GiB free for each run.
Set `BAZEL` to the absolute path of the standalone binary. From
the checkout root with the default Cargo target directory, run

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service disposable::
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test disposable_edges -- --test-threads=1
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test disposable_edges -- --ignored --exact large_transfer::disposable_large_transfer_at_128_mib
cargo build --locked --offline --release --manifest-path native/service/Cargo.toml --bin forge-service
scratch=$(mktemp -d "${EXT4_ROOT:?}/forge-large-outputs.XXXXXXXX") &&
bash test/disposable-cache/large-outputs.sh \
  "$PWD/native/service/target/release/forge-service" "$BAZEL" "$scratch"
```

The ignored test runs the full 128 MiB transfer and recovery case.
The [Bazel drill](../test/disposable-cache/large-outputs.sh) uses two
edges, two action stores and two CAS owners. It builds a 16,777,254-byte
output and a 34-byte canary, then disables uploads. Each edge must return
two hits. With owner zero stopped, the large output must rebuild locally
and the canary must still hit. Reopen the original owner. Each edge must
again return both hits. Require matching file hashes, store identities
and layout, followed by `FORGE_DISPOSABLE_LARGE_OUTPUTS_PASS`.
The scripts leave evidence under the scratch directory. This trial
covers one host and a fixed layout. See the [operator guide](DISPOSABLE_LARGE.md)
for deployment limits.

To capture device work per build, use an otherwise idle guest with
scratch on a separate whole virtio disk. Build the `disk-deltas`
example in release mode. Set both `FORGE_COST_DISK_STAT` to that
disk's path, such as `/sys/class/block/vda/stat`, and
`FORGE_COST_DISK_DELTAS` to the absolute path of the built example.
Pass a new empty directory to the drill. Each phase saves a before,
after and drained sample plus separate build and drain reports.
Count both windows. Device totals include Bazel, logs, scratch, indexes
and payloads on the same filesystem. They cannot isolate a cache
process or estimate a physical write ratio from output file sizes.

### Expand while serving large outputs

Run the large transfer tests above, then use a second empty ext4
directory for the [Bazel append drill](../test/disposable-cache/large-growth.sh).

```sh
scratch=$(mktemp -d "${EXT4_ROOT:?}/forge-large-growth.XXXXXXXX") &&
bash test/disposable-cache/large-growth.sh \
  "$PWD/native/service/target/release/forge-service" "$BAZEL" "$scratch"
```

The seed build uploads two outputs. Five fresh output bases must return
two remote hits apiece with uploads disabled across prepare, activation
and cold reopen. The added store must stay empty through those reads.
Then upload one fresh 16,777,232-byte file, check its bytes on that
store and read it through the other edge with uploads disabled. The
original payload segment may grow slightly because Bazel also uploads
the new action and command. Check the unchanged prefix and both segment
hashes across the final hit. Require `FORGE_DISPOSABLE_LARGE_GROWTH_PASS`.
This trial measures placement and delivery. It cannot count transferred
bytes or device operations.

Two ARM64 Linux runs with Bazel 7.6.1 each passed all eight builds.
In both runs the original segment grew by 470 bytes on the fresh
upload. Its previous contents stayed intact. An earlier check that
required an unchanged segment length failed because other objects
also reached the original owner. The final hit changed neither segment.

Separate Rust cases exercise two enrolled roots at different phases,
a held 64 KiB prefix whose upload finishes after activation, and a
restart with the original owner offline. The prefix check needs access
to the fixture child's `/proc` file descriptors.

## Large one-copy download window

Use Linux with a local filesystem supporting the
[large edge spool](DISPOSABLE_LARGE.md#keep-a-large-output-for-immediate-download).
The fixed test captures 16 MiB + 37 bytes and a small companion. It
checks owner read counts around complete on/off downloads and requires
the second distinct large action to miss while the first file is held.
It verifies that an expired healthy download returns to the owner.
Then kill the sole owner after a hit. Verify exact full and ranged
downloads, duplicate small batch results, a fresh action miss, a miss
on another edge and expiry. The live test repeats loss and expiry at
exactly 128 MiB. Unit tests check an expired file held by an outstanding
slice, cancellation and one remaining foreground slot.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service -- handoff
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test disposable_edges fixed_large_handoff -- --show-output
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test disposable_max_handoff -- --show-output
```

The shared Linux [port reservation test](../native/service/tests/support/restart_ports.rs)
holds a duplicate listener descriptor through release to model a concurrent
child before exec. A sibling must avoid the offline port. The test must
rebind the original address on its first attempt, and a second bind while
that listener is active must fail.

The maximum-size case has its own default Cargo target. Cargo finishes
one target before starting the next, so the 128 MiB proof does not
compete with the other large edge fixtures in the same test harness.
The fixture still reads the full output, range and companion batch
concurrently after killing the owner. Check the reported update and
lookup times separately. Both still use the service's ordinary proof
deadlines.

The service test profile uses release optimization level 3 for `sha2`
alone. Debug assertions and overflow checks remain enabled.
An unoptimized 128 MiB lookup exceeded the eight-second peer deadline on
hosted Linux. For a paired control on the same host, add
`--config profile.test.package.sha2.opt-level=0` before `--test` in the
last command. Keep failures and compare both timings. These runs check
the download contract. Measure production latency separately.

In the healthy comparison both lookups require two owner streams
because owner-local verification is off. The default full download
requires one additional origin stream and the protected download
requires zero. The known full payload length gives the transferred
payload bytes for that extra stream. This excludes HTTP/2 framing
and gives no measurement of disk writes or build latency.

## Resume an operator-managed append

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test disposable_edges rolling_expand_cli
```

Two real rolling edges keep their endpoints across two standard CAS
appends. The fixture discards the leader's prepare response and then
its activation response before the companion can save either. The
prepared follower reads a fresh upload from the active leader. Each
resume reads the durable service status, preserves completed evidence
and advances only the same approved append. The trial verifies old and
new payloads, an original action hit, exact placement reports and the
new owner's bytes. It refuses a stale head, incomplete roots, a wrong
pin, reuse of an occupied operation directory and a resumed old
operation after the next append. With only the first root prepared,
preview and apply refuse without creating a journal or changing either
durable root. An enrolled action owner is refused by preview, apply
and direct service prepare with both roots unchanged. The layout check
also covers original CAS ports and pins after replacement. Resume
preserves the root identities and membership. A large-profile fixture repeats the
interruption controls with typed large owners and separate spools.
The turnover-profile fixture repeats them with turnover owners and
checks that a live large owner with its valid pin is refused by apply
and resume before either root advances. It verifies reads through both
edges and checks pinned presence only on the intended new owner.
The wide-roster fixture starts with eight CAS owners, crosses to nine,
then appends a tenth using a compact predecessor receipt. It checks
mixed-view reads on both appends, direct reads from each new owner,
exact verified receipts at each root, idempotent resume and refusal
of a stale journal. Parser cases reject a mismatched roster diagnostic
and independently exercise the addition and total roster limits.
The journal lock fixture retains a duplicate directory descriptor. A
second journal must refuse while the first is active, then open
immediately after the first exits even while that descriptor is alive.
These are one-host process tests. They do not inject power loss or
measure transfer performance and device cost.

The nine-owner companion fixture also checks the paged capacity command
at starts zero and eight. It rejects a stale head, invalid starts, a
prepared root and strict mode combined with paging. A foreign owner at
an enrolled slot must return a pin refusal and null capacity. A separate
rolling unit case checks the exact eight and one owner destinations and
cycle pins with unequal scripted replies. It commits a real durable
prepare at the probe boundary and requires the page to discard a
successful observation. This unit case does not execute the wire probe. The old shared
deadline permits 128 probe windows at width 1,024, so 20 ms per window
would already exceed two seconds before other costs.

## Replace and expand a large rolling fleet

Run the mixed-size case on Linux with local scratch supporting the
[large edge spool requirements](DISPOSABLE_LARGE.md).

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test disposable_edges -- --exact large_rolling::large_rolling_replaces_then_appends_with_live_mixed_outputs
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test disposable_edges -- --ignored --exact large_rolling::large_rolling_at_128_mib
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test disposable_edges -- --exact large_rolling::repeated::large_rolling_second_append_retains_distinct_historical_homes
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service second_large_append_stops_on_terminal_middle_owner_error
```

Require two independent roots and both edge sessions to serve verified
bytes through a permanent owner stop, typed replacement and append. Check
the unaffected data, reject the wrong profile, pin and missing inventory,
and refuse both a staged write released after prepare and a new write
with its body still open. Refill the original output and sidecar without
republishing the action. The normal test uses 16 MiB + 1 byte. The ignored
variant uses exactly 134,217,728 bytes. Verify both direct destinations
and the active placement on the original client connections, then reopen
with the original state and spools. The normal case also stops one edge
and a selected replacement, completes the exact fenced roster and checks
that the remaining edge serves the unaffected action on its existing
connection. These cases passed in an ARM64 Linux guest. The 128 MiB
case exercises one addition. It does not cover the eight-owner limit.

The [two-addition test](../native/service/tests/disposable_edges/large_rolling/repeated.rs)
selects three large files whose buckets move from slot 1 to 2 to 3.
It writes one at each width, checks staggered activation and verifies
the actions and downloads after cold reopen. Initially the action
lookup succeeded while ByteStream returned `NOT_FOUND` for the oldest
file. The corrected download path passed the same test. It tries
eligible homes within one deadline, holding one transfer permit.
The last command checks that a late miss or an unclassified server
failure on the middle owner stops the lookup. The oldest copy must
receive no request, and the spool reservation must be available again.
These cases use loopback processes on one host.

The repeated standard and mixed-size append cases also warm RAM through
an intermediate owner, then compare RAM-enabled and RAM-disabled edges
after losing it. Require fresh action verification to miss and preserve
the other files. The mixed-size case checks a 1 KiB RAM budget under
pressure, a large stream miss and refusal of an oversized RAM setting.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test disposable_edges -- --exact rolling_expand::rolling_fleet_repeated_appends_preserve_historical_placements
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service coalescing_keys_include_the_last_historical_pin
```

## Verify owner-local proofs across repeated append

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test disposable_edges -- --exact large_rolling::repeated::large_rolling_second_append_retains_distinct_historical_homes
```

Run on Linux with the large spool prerequisites. The fixture records
ordered Verify attempts for an output above 16 MiB and a small sidecar
through 2, 3 and 4 owners. On the proof-enabled edge each lookup must
complete with zero payload Read calls. Compare the distinct copies,
a terminal error after a valid receipt, actual intermediate-owner loss
and fresh proofs after strict reopen. The same edge enables RAM with a
1 KiB payload budget. A verified download can survive intermediate-owner
loss while the action misses. A failed terminal status during Verify
still fails a lookup for a RAM-resident output. Check exact bytes after
eviction and confirm a CAS refill restores the action with a fresh proof.
The test measures RPC counts and integrity on loopback.

## Protected large receipt retirement

On a trusted Linux host use fresh disposable directories, with
`FORGE_TEST_ETCD` and `FORGE_TEST_ETCDCTL` set to the absolute paths of
etcd and etcdctl 3.7.5. Run from `native/service`.

```sh
cargo test --offline --locked --bin forge-service -- \
  frontend::cluster::catalog:: frontend::cluster::stream:: frontend::cluster::cas::
cargo test --offline --locked --test quorum_pool -- --ignored --test-threads=1 --nocapture \
  large_turnover_fences large_turnover_race large_turnover_rebuild large_protected_turnover_withdraws
```

Require four real-voter checks. A buffered duplicate paused across
activation must lose its old acknowledgement. Exercise a protected mark
with a live action on two routers. The action misses, direct CAS reads
still work, and cancellation restores the hit. A mark also blocks owner
replacement until cancellation. For an unreferenced large object, check
the exact revision fence, at least 60 seconds of grace, unchanged owner
data, one fewer receipt, a routed miss and successful republication.
See [the operator procedure](LARGE_RECEIPT_PRESSURE.md). These runs
exercise catalog headroom only.

## Storage per copy

Follow the [Bazel device comparison](BAZEL_BUILD_COST.md) for four
fresh guests running the same workload with one copy or three.
Retain both raw snapshots per phase, including zero-byte controls.
Require successful process shutdown and the final five-build receipt.
Use `cargo test --offline --locked --manifest-path native/service/Cargo.toml --example disk-deltas --example build-pair`
to check the counter arithmetic, exact receipt shape, ordering and
rejection of partial or duplicated measurements.

The [replica cost trial](REPLICA_COST.md) checks equal, bounded traffic
against one or three owners and reads every owner after restart. Run the
calculator and wire checks with locked dependencies cached.

```sh
cargo test --offline --locked --manifest-path native/Cargo.toml --no-default-features --example capacity --example copy-budget
cargo test --offline --locked --manifest-path native/service/Cargo.toml --example replica-cost --example quorum-load
```

## Retire and refill a dedicated large owner

Follow the [large volume procedure](LARGE_VOLUME_REUSE.md) with three
disposable owners. Use the test environment from the [protected large
withdrawal checks](#protected-large-receipt-retirement). From the root:

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml --lib -- sparse_ buffered_gap gap_reuse
cargo test --locked --offline --manifest-path native/service/Cargo.toml --lib large_retirement
cargo test --locked --offline --manifest-path native/service/Cargo.toml --test quorum_pool -- large_sweep_ --ignored --test-threads=1
cargo test --locked --offline --manifest-path native/service/Cargo.toml --features guest-lab --test quorum_pool -- large_sweep_repairs_receipt_republished --ignored --test-threads=1
```

Require the same pinned member after reopen, readable live data, absence
of the retired manifest and no file growth on the interior refill.
A wrong group, mixed selection or live receipt found before the barrier
must reject the sweep without changing owner files or the catalog.
A receipt republished during the audit can cause refusal **after** the
barrier. Require the local files to stay intact and read the new CONFIG
revision and repair state before retrying.
The guest-lab case republishes the selected digest after both absence
checks, while the stopped volume is locked. Require the new receipt and
repair ticket to appear together, then verify local removal before rejoin,
exact copies on all three original pins and zero debt with no file growth.
Exercise both the staged and buffered cases. After a short append in a
batch that already synced the gap, require strict reopen to expose
neither new object, retain prior data and admit the exact retry.

## Offline cache costs

Run the [synthetic comparison](CACHE_COST.md) and check the signed change
of −100,000 micros per successful build. Unknown cross-zone traffic must
keep the traffic total and share unknown. The CLI tests cover numeric
paths, environment rejection, differing windows and offline HTML output.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml --bin forge-service economics
cargo test --locked --offline --manifest-path native/service/Cargo.toml --test economics_cli
```

## Receipt queries for repeated actions

Run from `native/service` on Linux.

```sh
cargo test --offline --locked --features guest-lab --bin forge-service -- \
  catalog::operations::tests::hint catalog::hints action_read_cost \
  protected_lookup action_lookup_batch
```

The pinned client talks to fixture voters. Count fresh reads, owner
proofs and all attempted mutations. A cold miss for an unpublished action
uses one voter transaction and contacts no owners. For one and sixteen
outputs, require three transactions on the cold lookup, two on the repeat, no voter
mutations and a fresh owner proof in each case. The paired action and
download fixture checks three consecutive hits in each configuration.
It counts seven voter transactions for the actions alone. Downloads
have their own work. These counts measure requests. Disk activity and
latency need separate measurements.

Exercise a maximum-size action with sixteen receipts through cold, warm
and marked CONFIG reads. Replace an action while the old receipts still
exist. Test a changed dependency set at the same hinted revision, missing
and damaged receipts, an unpublished large replacement and a change to
seventeen outputs. After a protected mark, new hits must stop before
owner I/O and prior clients must still be able to download. Also change
placement after the final owner read and require the fence to reject
the hit.

## Small action dependency verification

Run the pinned owner and fake-voter fixtures with one offline job.

```sh
cargo test --offline --locked --jobs 1 \
  --manifest-path native/service/Cargo.toml --bin forge-service action_lookup_batch::
```

Expect one owner batch for eight distinct 4 KiB dependencies in one
group. The fixtures also check corruption, owner identity refusal, a
missing receipt, a CONFIG change during verification, and unary queue
pressure. A singleton lookup still needs one owner stream. Publishing all
eight dependencies in a healthy group still needs a stream from every pin
for each distinct dependency.

The [paired driver](../native/service/examples/quorum-load/README.md#nonempty-actioncache-hit-width)
covers 1, 8 and 64 dependencies on two groups. Its owner RPC expectations
include setup, readbacks and warm calls. Compare the separate timed width
samples and record faults or incomplete runs. Test ordinary CAS pressure
separately to check for shared unary capacity contention.

Use the [four-arm fixture](../test/guest/action-lookup/README.md) for a
fixed 22-file comparison. In one run, control `c63c5ce0` and candidate
`14e61f17` ran with the same candidate driver on one Linux ARM64 guest,
four vCPUs, 4 GiB RAM, six owners and three local voters. The routers
used the two-ack policy with no RAM cache or in-place verification.
Each row shows the first lookup after publication, then percentiles over
32 serial lookups after four warm-ups. All times are in milliseconds.

| Arm in run order | First | p50 | p95 | p99 |
| --- | ---: | ---: | ---: | ---: |
| Control 1 | 2.695 | 2.302 | 2.511 | 2.533 |
| Batched 2 | 1.208 | 1.176 | 1.586 | 1.648 |
| Batched 3 | 1.288 | 1.047 | 1.150 | 1.401 |
| Control 4 | 2.874 | 2.252 | 2.710 | 2.935 |

Both groups returned exact bytes. With 17 files on one group and five
on the other, the owners received 22 stream requests per hit on control
and three batch requests per hit on the candidate. Both verified
90,112 logical bytes per hit. Stream bytes are derived from the known
4,096-byte objects and origin counts. Device I/O, wire bytes and
concurrent traffic were outside this run. The p99 is the largest sample.

An earlier trial stopped during voter shutdown. The harness now allows
ten seconds for cleanup outside the timed calls and rejects forced
termination. Regression tests first reproduced four failures on the
initial implementation. They check that an earlier miss cannot hide
another item's corruption, a fallback miss cannot clear a prior
integrity or availability error, and a rebuilding catalog keeps the
streaming path. A successful verified retry may still complete the hit.

## Weighted cache-hit evidence

Run the [paired Bazel log comparison](CACHE_DIAGNOSIS.md#weight-remote-hits-by-reference-execution-time)
on two completed builds with fresh output bases. Check exact reference
nanoseconds, coverage when a spawn changes, and full exclusion of
ambiguous or contradictory records.
For the [three-log comparison](CACHE_DIAGNOSIS.md#compare-two-logs-against-one-reference),
require the same action in both arms before it contributes to the paired
delta. The fixtures cover changed keys and equal-weight disjoint matches.

For a reproducible Bazel 7.6.1 gate, run the
[Rust workspace trial and its offline weighted acceptance check](../test/team-workspace/README.md#check-execution-time-weighted-cache-hits).
It checks the original logs, the edit and repeat, a cold control, and a
private copy with one hit marker removed.

Run the [paired acceptance check](../test/team-workspace/PAIRED.md)
against the same four logs. In an ARM64 Linux release replay, 13 eligible
local actions accounted for 782 ms. Eleven actions matched after the edit,
covering 779 ms. The independent checks covered nine comparisons. Turning
one hit into a known miss lowered paired credit by 118 ms. Omitting that
row instead lowered matched coverage by 118 ms and left a zero delta on
the smaller cohort. Recompute weights from each capture. Durations vary
across captures.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml --bin forge-service explain
cargo test --locked --offline --manifest-path native/service/Cargo.toml --test explain_build
```

## Striped catalog accounting

Use the [accounting decision](decisions/0036-striped-receipts.md) and
the [pressure launcher](../native/service/examples/quorum-pressure/README.md).
On Linux, set `FORGE_TEST_ETCD` and `FORGE_TEST_ETCDCTL` to absolute
paths to trusted local binaries. Use a private empty scratch directory.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml --bin forge-service frontend::cluster::catalog::
cargo test --locked --offline --manifest-path native/service/Cargo.toml --test quorum_striped -- --ignored --test-threads=1
cargo test --locked --offline --manifest-path native/service/Cargo.toml --example quorum-pressure
```

Require six voter scenarios. Check concurrent independent publishers,
action usage, renewed tickets with single charges, cold rejection of a
recreated counter, refund and stale-birth refusal, and an online append
of receipts newer than the last action update. The queued singleton
case must preserve action charges, exact receipts and repair through
rejoin. The original growth
cutoff failed that append with invalid migration coverage. Both profiles
must still reject mismatched bootstrap identities.

A separate local pressure run used release `ac6db29a` for every arm
with four ARM64 vCPUs, approximately 3 GiB of guest memory and one
fresh 768 MiB ext4 device shared by six owners and three voters. Two
routers served 16 clients with 1,024 singleton 4 KiB writes starting at
100000. Use `healthy singletons 16 100000 1024` in the launcher, with
`--striped` before the executable paths for the middle two runs.
Inspect the embedded load record even when the launcher exits nonzero.

| Catalog | Acknowledged | Verified | Write wave ms | Write p99 ms |
| --- | ---: | ---: | ---: | ---: |
| Shared | 22 | 22 | 3137 | 102.29 |
| Striped | 24 | 24 | 3262 | 113.79 |
| Striped | 22 | 22 | 3171 | 110.01 |
| Shared | 28 | 28 | 3195 | 107.12 |

**All four runs failed.** The routers classified the other 4,000 calls
as exhausted owner unary queues. The device was shared within a single
guest and no unaffected throughput baseline was established. This
run identifies an admission bottleneck. It cannot establish a catalog
throughput improvement.

The [follow-up comparison](STRIPED_PRESSURE.md) used queued owner
writes in both modes. All 24 runs confirmed every item. Healthy
write waves were 2.6% shorter with striped counters. Read waves were
1.09 ms longer. Repeat with separate data and metadata disks.

## Two receipt authorities on one test instance

Run the following from the repository root:

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service -- --exact \
  frontend::cluster::catalog::operations::tests::partition_receipts::partition_receipts_cross_seeded_cap_and_refuse_without_same_home
```

Require one named passing test. The fixture drives singleton CAS calls
through one loopback listener into two independent catalog ledgers and
pinned owner triples. A third-owner refusal leaves two owner copies and
no catalog charge. After a committed receipt reply is lost, an explicit
retry must preserve the same receipt revision and leave the other
authority untouched. The quota baseline is seeded. Voter replies use
transaction fixtures, and this test provides no deployed partition
profile or restore evidence.

## Concurrent batch publication

For current disk-backed admission, use the
[shared-device commands and results](BATCH_ADMISSION.md). From
`native/service` run the following focused checks.

```sh
cargo test --offline --locked --bin forge-service logical_admission
cargo test --offline --locked --bin forge-service write_wait_oracle
cargo test --offline --locked --bin forge-service batch_wait_tests
cargo test --offline --locked --bin forge-service -- queued_ grouped_ singletons::
cargo test --offline --locked --example quorum-load --example quorum-pressure
```

Require queue rejection before a fourth writer contacts an owner,
cancellation without a leaked permit, and a full three-member write
after cancellation. A late permit cannot extend the shared wait.
Check receipt timing for all calls and successful calls independently.

### Historical memory filesystem trial

Use the [pressure launcher](../native/service/examples/quorum-pressure/README.md)
and [admission decision](decisions/0029-batch-publication.md). Run each
arm in its own Linux guest with 4 ARM64 vCPUs, 4 GiB RAM, an empty 1 GiB
tmpfs, three 3.7.5 voters, six 32 MiB owners and two routers. Require two
acks, no router RAM and the same capacity probe settings on both arms.
Use the release musl binaries. Only the service changes. The baseline
source at `64fee985` matches `76387e23` for the service and its locked
dependencies. Keep the new launcher and load driver for both.

Pass `healthy MODE CLIENTS 100000 COUNT` after the output directory.
Each input is 4096 bytes. Run baseline, candidate, candidate, baseline
for each row pair. Each cell lists the two observations in run order
within its arm. Readback counts cover the timed opposite-router wave.
Write time covers the whole wave, including refused requests. Compare
acknowledged work alongside wall time.

| Mode | Clients | Offered | Service | Acknowledged | Read back | Write ms | Write RPC p99 ms |
| --- | ---: | ---: | --- | --- | --- | --- | --- |
| singletons | 1 | 128 | baseline | 128, 128 | 128, 128 | 120.3, 120.4 | 1.3, 1.4 |
| singletons | 1 | 128 | candidate | 128, 128 | 128, 128 | 129.4, 134.4 | 1.6, 2.0 |
| singletons | 4 | 512 | baseline | 511, 510 | 511, 510 | 234.2, 237.3 | 4.2, 4.6 |
| singletons | 4 | 512 | candidate | 512, 512 | 512, 512 | 227.6, 224.9 | 3.2, 3.1 |
| singletons | 16 | 512 | baseline | 390, 376 | 193, 227 | 231.0, 285.5 | 14.2, 17.4 |
| singletons | 16 | 512 | candidate | 512, 512 | 512, 512 | 107.8, 110.1 | 5.6, 5.3 |
| receipts | 16 | 512 | baseline | 256, 256 | 256, 256 | 17.6, 18.5 | 14.3, 15.3 |
| receipts | 16 | 512 | candidate | 512, 512 | 512, 512 | 21.9, 23.4 | 15.3, 19.5 |

All audited receipt counts matched acknowledgements. A separate
reconciliation verified the remaining 197 and 149 acknowledged objects
in the two 16-client singleton baseline runs. Both runs still failed.
The candidate took longer to finish the batched waves while accepting
twice as many objects. Short one-client writes slowed down as well.

Repeat singletons with one client and 1,024 items in the same order,
then reverse the order for a second block. All eight waves completed.
The first block took 984.8 and 948.0 ms on the baseline and 798.8 and
795.1 ms on the candidate. The reversed block took 846.6 and 868.5 ms
on the baseline and 964.7 and 966.8 ms on the candidate. Both middle
pairs were faster than their outer controls. The sign changed with
order, so this trial cannot isolate a one-client improvement.

Repeat with `owner-down singletons 16 100000 512`. Kill owner 19101
before the first write. The earlier queue-only version missed one
acknowledgement in four of six trials. A bounded pause after conflicts
still failed two of eight. With the failed-compare read enabled, all
eight fresh trials acknowledged, cataloged and read all 512 objects.
Each had exactly 249 repair tickets, so the inner healthy verdict
correctly failed. After strict reopen, debt reached zero in 5.08–5.14 s.
In each trial the launcher then read 1,019,904 bytes across the 249
affected objects directly from the original pinned store. It required
byte equality, pinned health and a final catalog audit with data
traffic stopped. All eight outer recovery verdicts passed.

These runs cover short bursts on one machine. They exclude disk flush
costs on real storage, independent host loss, tail latency under prolonged
load and the performance of an entire build.

## Owner address resolution

Run the portable resolver check from the repository root with Rust 1.89
or newer.

```sh
bash test/guest/test-owner-address.sh
```

Both builds verify loopback routing for ordinary commands. The second
build selects the fixed guest profile, checks every owner link, and
requires refusal for an unknown port or an unsupported bootstrap. This
check opens no sockets. The [reclaim process drill](#recover-space-after-team-growth)
checks the pinned survivor RPC on loopback.

## Recover space after team growth

The Linux matrix has separate `voter-reclaim` and `voter-sweep` jobs.
Each runs two exact `quorum_pool` cases and uses the pinned voters and
process checks from the loss drills. The reclaim cases cover completed
reclamation and refusal with a substitute survivor. The sweep cases
cover standard refusal and republication, and large-owner reuse after
strict reopen. The large case requires at least 768 MiB of disposable
scratch and waits through the real retirement grace period.

```sh
bash scripts/verify-linux.sh voter-reclaim
bash scripts/verify-linux.sh voter-sweep
```

On a Linux AMD64 runner with an absolute private `RUNNER_TEMP`, these jobs
have 12 minutes each. Reclaim gives each case 160 seconds before TERM.
Sweep gives the standard case 160 seconds and the large case 250 seconds.
Each case then has a five-second kill grace.

Use disposable Linux volumes. Run the [owner procedure](QUORUM_RECLAIM.md).
For the voter test set `FORGE_TEST_ETCD` and `FORGE_TEST_ETCDCTL`
to absolute paths to the 3.7.5 binaries.

```sh
bash deploy/team/test-owner-reuse-gaps.sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test owner_gap_reuse
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test quorum_pool -- --ignored --test-threads=1 reclaim
```

The shell check runs the kit against a fake owner. It exercises all six
slots, malformed markers, environment isolation and the default limits.
The Rust owner suite starts real services. Check a full segment with and
without reuse, mixed grouped admissions, exact bytes after a process
kill, incompatible modes, damaged payloads, unpublished tails and
refused local action publication. The voter tests require that reclaim
preserve routed reads and the catalog, reject a stale source or missing
current evidence and release the exclusive owner before a blocked report
finishes. An owner with a different pin at the expected survivor port
must leave the source payload, raw CONFIG row and revision, repair debt,
and receipt, action and usage rows intact. Exercise a retry from the
input cursor after interruption.

For an installed rehearsal, write two distinct action closures before
the append, one staying and one moving. Reclaim the moved objects
from two original owners separately. With each source still stopped
publish another action with three new blobs on its original group.
Require two direct copies per blob, three repair tickets, all tickets
drained after rejoin and exact readback after cold boot.

On one ARM64 Linux guest with systemd and ext4, `58b7fec9` finished
with 12 receipts and four actions. Each source removed 139,543 logical
bytes. The first segment shrank by 139,543 bytes and the second by
zero. Foreground writes followed apply while each source was down.
This does not measure simultaneous writes inside apply.

To distinguish reusable space from trimming, cap the second owner at
its observed segment length. Insert a routed object that shares a
live prefix and needs a new 8 KiB chunk. First require repair debt
with ordinary append. Restart the same pinned owner with reuse enabled.
Verify debt drains, every previously live byte remains intact, the
expected interior extent changes and the segment length stays fixed.
Repeat the exact checks after a cold boot.

On a clone of that guest, an owner at `a2021441` used a test-only service
override for the cap and opt-in. The 62,605-byte object shared 54,413
bytes. Only the interval from 176,128 through 184,319 changed in the
607,968-byte segment. The test used one physical host and one specific
gap. A fragmented workload can still refuse writes.

## Recover a lost team volume

Follow the [two-copy procedure](QUORUM_REPLACE.md) in a disposable
Linux environment. Use absolute paths to etcd and etcdctl 3.7.5 in
`FORGE_TEST_ETCD` and `FORGE_TEST_ETCDCTL` for these two real voter tests.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test quorum_pool -- --ignored --test-threads=1 replace::
```

One test exhausts the new owner's quota and verifies the published
selection, refusals on stale inputs, recovery through the original
bootstrap, five receipts and three actions. It drains repair and appends
a third triple. The other kills the copy worker after the first copy
while another is blocked. It checks the partial state, publishes through
the surviving routers, rejects a stale claim and requires takeover to
scan again. Confirm the same pins and exact results after strict reopen.
Exercise capacity reporting and the installed wrapper with the
[persistent service checks](#persistent-team-service) below.

For the installed test, complete the [live expansion](TEAM_ACCEPTANCE.md#3-append-a-triple-and-strictly-reopen)
on isolated test volumes. Select an owner that holds known outputs.
Stop its unit and preserve its original files offline. Require six exact
Bazel hits on an empty output base with uploads disabled. Check the
partial summary before and after provisioning the new owner. Complete
replacement and check the assignment, all six pins and ticket count.
Stop every unit, reboot on the same volumes, check all identities again
and repeat the six hits. Confirm that no retired file changed.

An ARM64 Linux guest ran this sequence at `bb8ae6e5` with real systemd
user units and a private ext4 image. A first cold build reported an upload
warning despite a successful Bazel exit. The harness rejected the run
before disk loss. The RPC status was unavailable and the cause remains
open. The same three-job build on a fresh image with diagnostic logging
passed. With owner 19105 offline the six actions hit. Both the missing
and unselected owners produced incomplete reports. Selection advanced
generation 2 to 3. The worker covered 22 receipts and verified the seven
affected objects (983 logical bytes). Both boots ended with all 12 units
inactive. All six actions hit on the second boot with the original
bootstrap, matching installed binary and six post-replacement pins.
These small trials exercise the protocol and leave sustained availability
and throughput on independent disks open.

## Delayed downloads during retirement

Run on a disposable Linux machine with three local voters. Set
`FORGE_TEST_ETCD` and `FORGE_TEST_ETCDCTL` to the absolute paths of
matching 3.7.5 binaries. Allow four minutes for the real clock checks.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service -- protected turnover catalog::routes
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test quorum_pool -- --ignored --test-threads=1 --nocapture \
  retire_action::protected:: retire_action::held_download:: \
  retire_action::quorum_retire_action_checks
```

In the ARM64 guest all three voter cases passed. The legacy control
returned a hit, retired the action and receipt, then received
`NOT_FOUND` before any owner sweep. In the [protected
case](QUORUM_TURNOVER.md#verification), dependent lookups missed
while the previous output remained downloadable 50 seconds into a
new worker's wait. Cancellation and a new mark invalidated the old
worker. An interrupted wait provided no credit to its replacement.
After retirement, the direct download missed. Check the separate
unit cases for in-flight activation, Tree dependencies and the final
CONFIG comparison. This covers a small manual retirement on one host.

## Retirement at both catalog limits

Run the [small retirement and sweep drills](QUORUM_TURNOVER.md#verification)
first. For these tests use trusted absolute paths in
`FORGE_TEST_ETCD` and `FORGE_TEST_ETCDCTL` to etcd and etcdctl 3.7.5.
Use an isolated Linux TMPDIR with at least 1 GiB available. Run these
sequentially, with up to ten minutes for the action trial.

The first command checks that retirement blocks stale reads on the same
warm router, including through batch and range requests. It also checks
that marking and preparing growth exclude one another, then exercises a
live append and writes to the new cohort. Both passed on Linux with real
voters. The second command checks a sparse catalog with
a final protected action and a dense prefix spanning several pages.
The last two commands fill the catalogs separately.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test quorum_pool -- --ignored --test-threads=1 turnover_growth:: turnover_ram::
FORGE_TEST_TURNOVER_WINDOWS=1 cargo test --locked --offline \
  --manifest-path native/service/Cargo.toml --test quorum_pool -- \
  --ignored --exact turnover_windows::sparse_skewed_action_pages_preserve_the_late_dependency
FORGE_TEST_TURNOVER_CAPACITY=1 cargo test --locked --offline \
  --manifest-path native/service/Cargo.toml --test quorum_pool -- \
  --ignored --exact turnover_capacity::receipt_turnover_releases_capacity_to_second_router --nocapture
FORGE_TEST_TURNOVER_ACTIONS=1 cargo test --locked --offline \
  --manifest-path native/service/Cargo.toml --test quorum_pool -- \
  --ignored --exact turnover_actions::full_action_catalog_retires_one_orphan --nocapture
```

The original one-row walker at `422f444e` ran in two separate ARM64
Linux guests. Each run used a debug service, three real
voters, three owner processes, two independent routers and memory-backed
scratch on one host.

| Limit | What the test observed |
| --- | --- |
| 65,536 receipts | A full scan selected 16 candidates in 1.05 s. Retiring two let the second router admit precisely two more. The next distinct write was refused. After reopening one router and all owners, the protected action and new blobs remained readable and the withdrawn keys missed. Direct owner reads still found the old bytes. |
| 16,384 actions | At 1,146,880 charged bytes, selection found one orphan in 5.12 s. The action count blocked a further admission. The operator could not retire a referenced blob. The successful retirement scanned for 5.08 s. All 21 reads and 21 writes succeeded, 20 of each during retirement. The final cut accounted for all 21 new receipts and the original protected output was present on every owner. |

### Bounded action scan

Check the complete historical walk with three local etcd 3.7.5 voters
on Linux. Set `FORGE_TEST_ETCD` and `FORGE_TEST_ETCDCTL` to absolute
paths. Allow 1 GiB of private scratch space in `TMPDIR`. Run this test
alone with no other requests to these voters.

```sh
FORGE_TEST_TURNOVER_TRACE=adaptive cargo test --locked --offline -j 1 \
  --manifest-path native/service/Cargo.toml --test quorum_pool -- \
  --ignored --exact turnover_actions::turnover_trace::full_cheap_action_scan --nocapture
FORGE_TEST_TURNOVER_WINDOWS=1 FORGE_TEST_TURNOVER_ACTIONS=1 \
  cargo test --locked --offline -j 1 --manifest-path native/service/Cargo.toml \
  --test quorum_pool -- --ignored --nocapture --test-threads=1 \
  turnover_windows:: turnover_actions::full_action_catalog
```

The [trial source](../native/service/tests/quorum_pool/turnover_trace.rs)
explains how to run the identical fixture against `c5a905e1`. The v3
catalog holds 16,384 actions with 32,836 charged bytes, distributed
evenly by first digest byte. The last action contains the protected
dependency. The operator selects an orphan and retires it under a mark.
Each operation checks the voter transaction count independently. The
table excludes the five other transactions per operation from page
counts. Times include process startup and catalog calls.

| Internal row limit | Page calls per scan | Median selection | Median retirement |
| --- | ---: | ---: | ---: |
| 8 | 2,048 | 599.5 ms | 625.0 ms |
| 64 | 256 | 126.7 ms | 116.3 ms |

These are four runs per limit on fresh local ARM64 Linux guests, debug
builds, without foreground requests. The 64-row series followed the
eight-row series. Treat times as illustrative. Repeating the final
fixture confirmed 256 pages for each operation. The v4 withdrawal wait
is separate. Neither catalog limits nor full scan complexity change.

The skew tests protected a nested child at 4,194,304 charged bytes
and at 4,194,305, across the switch to eight-row pages. In a separate
full-catalog traffic run with 1,146,880 charged bytes, 19 reads and 16
writes succeeded, including 16 reads and 13 writes during retirement.
This fixture uses a short initial burst to overlap the faster scan. Its
counts cannot be compared directly to the slower cadence below.

A repeat completed all 15 reads and 13 of 14 writes. One write returned
`ABORTED` because the receipt lifecycle changed while its owners were
writing. During retirement 13 reads and 11 writes succeeded alongside
that abort. Both routers verified the 13 acknowledged payloads and
reported the aborted item absent. Unpublished bytes can remain on an
owner. A passing integrity check does not imply uninterrupted admission.

### Eight-row operator pages

With the same guest profile, the eight-row walker at `92cf9e8e` found the
orphan at 16,384 actions in 644 ms and completed retirement in 654 ms.
Three reads and three writes succeeded, two of each during retirement.
The final revision contained all three new receipts, and all three
owners retained the protected output. The action fill took 27.06 s
compared with 23.97 s on the first run. At 65,536 receipts the selector
took 1.64 s compared with 1.05 s. The optimization targets action
scans. Receipt scanning still walks the entire receipt set. These
observations are individual runs with different foreground overlap.

The additional sparse trial uses a directory-enabled router. It
protects a Tree leaf in the final range while the preceding keys share
a dense prefix. It exercises a durable mark, cancellation and refusal
to retire the protected output. The first fixture omitted the directory
flag and attempted inline log bytes. The corrected trial varies legal
file metadata and keeps the implicit empty file out of the receipt set.

The voter oracle reads the full action count through a one-key JSON
range, then checks usage at the returned revision. The first attempt
used a count-only option incompatible with JSON in this etcdctl version.
The scan timings are individual observations at low foreground load.
They do not establish a sustained eviction rate, durability under power
loss or latency on independent hosts. Test the separate
[64 MiB action byte limit](#shared-catalog-at-the-action-limit) as well.

### Shared large action pressure

On Linux, point the tests at the pinned etcd binaries and an empty disposable
temporary directory with at least 1 GiB free. Run them serially. Each starts
its own three voters. See the [operator guide](LARGE_ACTION_PRESSURE.md)
for the scope of retirement and the protected download check.

```sh
export FORGE_TEST_ETCD=/absolute/path/to/etcd
export FORGE_TEST_ETCDCTL=/absolute/path/to/etcdctl
export FORGE_TEST_ACTION_PRESSURE_COUNT=1
cargo test --offline --locked -j 1 --manifest-path native/service/Cargo.toml \
  --bin forge-service pressure_watch_drains_count_quota_to_low_water -- --ignored --test-threads=1
cargo test --offline --locked -j 1 --manifest-path native/service/Cargo.toml \
  --test quorum_pool large_action_byte_pressure -- --ignored --test-threads=1
```

The count test runs the worker steps without pacing, with a 300-second
deadline. It fills 16,384 rows and checks the survivors and exact charge at
13,107. The byte test fills the independent 64 MiB budget, interrupts a
running watcher, reconciles the removed rows, and checks that an outstanding
download still returns the original bytes. Neither test measures disk reclamation.

### Receipt pressure and owner reuse

Use the disposable Linux scratch directory and three-voter prerequisites
above. Run the full catalog test separately. The following smaller trials
check [plan](QUORUM_TURNOVER.md#plan-a-batch) against the original preview,
including two placement groups and a receipt with both repair debt and
an action reference. A second fixture puts 520 rows behind one prefix,
checks the final page and requires malformed state to stop selection.
A third retires and replaces three cohorts and checks stale commands
and a cold reopen.

```sh
FORGE_TEST_TURNOVER_REUSE=1 cargo test --locked --offline \
  --manifest-path native/service/Cargo.toml --test quorum_pool -- \
  --ignored --test-threads=1 --nocapture turnover_plan:: turnover_loop:: \
  turnover_receipt_edges:: turnover_reuse::
FORGE_TEST_TURNOVER_REUSE=1 cargo test --locked --offline \
  --manifest-path native/service/Cargo.toml --features guest-lab \
  --test quorum_pool -- --ignored --test-threads=1 --nocapture turnover_reuse::
```

At `fd64794a` the default build filled all 65,536 receipts with one
protected action. The plan found 65,534 eligible rows and 262,136 logical
bytes. It returned the same 16 candidates as the preview. The second router
filled two freed slots in each of three rounds. Every extra distinct write
was refused. Selection took 284 ms and the plan took 275 ms on this run.

For a paired comparison, build the `guest-lab` debug service at
`933ee509` and `fd64794a`. Use the **same** `quorum_pool` test executable
from `933ee509` and place the service under test at the path that Cargo
embedded in that executable. Run the `turnover_capacity` command's exact
test once per fresh guest in the order old, new, new, old. Each ARM64
guest had four virtual CPUs, 4 GiB RAM, a 1 GiB scratch tmpfs, three
voters, three owners and two routers. The 16-entry selector at the receipt
limit took 999, 223, 223 and 1,020 ms respectively. The common fixture
checks one retirement and refill. These four times cover selection alone.
They say little about simultaneous foreground latency or disk writes.

The reuse case fills one owner to a 20 KiB segment ceiling. It stops
that owner, checks two surviving copies, sweeps two retired manifests
and requires three 4 KiB blocks to fit between the original live guards.
Reopen the same owner and router. Require zero debt, exact action hits,
all assigned copies and no routed access to the still-retired object.
The test reports logical gap reuse. It measures neither device writes nor
filesystem free space.

The default case republishes after the sweep. The Linux `guest-lab`
case pauses the command after its final absence check, while it still
owns the stopped store. Require a fresh read and a new receipt with repair
debt before releasing it. The original manifest must disappear and the
new incarnation must be repaired. This is a controlled ordering test.
The gated timing includes the pause. Both orders passed on Linux.
In the gated run the sweep held revision 15, the fresh receipt and debt
appeared at revision 16 and the repaired store reused 12 KiB without
extending its 20 KiB segment. The ungated run alone cannot establish
whether any complete read overlapped the sweep.

The second `guest-lab` case disconnects the controller at the same
pause. It requires a failed command, a released lock and every original
manifest on strict reopen. The committed barrier survives. The stale
operator revision must fail. In the observed run the barrier advanced to
15, retry advanced it to 16, and the new receipt and debt committed at
17. Repair reused the same interior space.

## Shared catalog at the action limit

Run the [inventory checks](QUORUM_INVENTORY.md) and the
[real voter drills](QUORUM_ACTION_RETIRE.md#verification) in a disposable
Linux environment. With both routers running, publish 64 distinct 1 MiB
results referencing one blob. Require `ResourceExhausted` on the next
result, retire one observed version and retry through the second router.
Verify exactly one receipt, 64 actions, 64 MiB charged and the same bytes
through both routers and all three owners. This exercises the application
quota with larger test voter backends. It gives no evidence of reclaiming
etcd file space or payload bytes.

## Packed upload replay

Run from the repository root on Linux.

```sh
cargo test --offline --locked --manifest-path native/Cargo.toml --no-default-features --lib -- packed_tests
cargo test --offline --locked --manifest-path native/service/Cargo.toml --lib -- packed_replay
```

Check the 64-chunk and 4 MiB limits, short scratch reads, repeated
chunks, altered bytes, length mismatch, transaction failure and adjacent
live data. Use the [paired trial](PACKED_UPLOADS.md#reproduce) for owner
call counts, device writes, skipped reads and strict reopen. Preserve
failed arrivals when comparing mixed-load latency.

## Committed reads during admission

From `native/service` on Linux, run the storage, RPC and trial fixtures.

```sh
cargo test --offline --locked --lib -- store::large_snapshot:: store::snapshot:: store::large_read::
cargo test --offline --locked --bin forge-service -- bytestream::view bytestream::batch_view_tests local_verify::
cargo test --offline --locked --example streamed-owner-cost -- contention::
```

Hold admission after the inner commit, with the exclusive backend lock
still held. Require a read of the prior object and a miss for the new one.
Verify whole batches, presence, write status, member identity and the
first read after release. Cover two queued writers, commit failure,
unwind, cancellation, wrong identity, extent bounds and corruption outside
a requested range. Reproduce [the mixed trial](READ_CONTENTION.md) with
pinned service binaries. Include every skipped slot in the outcomes.

## Repeated large uploads

From `native/service` on Linux with anonymous scratch support, run

```sh
cargo test --locked --offline --test large_boundaries --bin forge-service --example streamed-owner-cost -- repeat_ repeat:: writeback:: pause::
```

Hold two repeats open and check the owner has no scratch files for those
requests. Check the third upload is refused, cancellation restores both
slots, and both a wrong request and damaged resident bytes fail. Keep the
strict restart checks. The writeback harness must exit its runtime even
if the kernel still has the flush in progress. Follow the
[ordinary and paused trials](REPEAT_UPLOAD_COST.md#reproduce-on-disposable-volumes)
on fresh guest filesystems. Keep every pair, including unchanged write
counts, and reject incomplete runs.

## Persistent large files

Run the [large launcher acceptance](../test/try-forge/large/README.md)
on a disposable Linux volume with standalone Bazel 7.6.1 and the
locked Cargo dependencies cached. Reserve at least 2.5 GiB for the
fixture in addition to the Cargo target. The supervisor needs four
fixed loopback ports and one dynamic inventory port.

```sh
bash test/try-forge/large/run.sh
```

The checked-in test passed on ARM64 Linux with ext4. It produced a 134,217,728-byte
file and a 31-byte companion in a single action. The first build ran
locally. Warm and strict-reopen builds each recorded one remote hit
and zero local executions on a fresh output base with uploads disabled.
Both files matched independently computed digests. All three owners
indexed the large file before the restarted client ran. The large file
exceeds the router RAM admission limit. Missing scratch left the fresh
cache path absent. A separate wrong-profile restart preserved the store.

Run the process checks serially with room for three replicas and scratch.
Use a new disposable directory for `TMPDIR` with at least 1.25 GiB
free on a filesystem supporting anonymous temporary files. From `native/service` run

```sh
cargo test --locked --offline --test local_cluster -- --include-ignored --test-threads=1 large:: large_growth:: large_restart:: large_lease:: large_pressure::
cargo test --locked --offline --test large_cluster -- --include-ignored --test-threads=1 supervised_file:: large_refusal::
```

These checks passed on ARM64 Linux. They verified that only one of two
simultaneous fresh launches could claim the same scratch directory,
that a quota refusal left earlier hits usable and that an acknowledged
write survived a managed owner restart and repair. A separate live
append kept the original connection serving during copy, then reopened
with the committed membership. A second growth check published one
action with a 128 MiB file and a 97-byte companion. The file moved to
the new triple. The companion stayed on the original triple. The test
stopped the original owners and read back the entire file directly
from each destination. After strict reopen, it checked the action hit,
the file through the router and the companion at each original owner.
Check [the limits and downgrade procedure](decisions/0028-large-action-files.md)
before enabling large actions. None of these trials used independent hosts.

## Nearby owner reads

From `native/service` on Linux, set `FORGE_TEST_ETCD` and
`FORGE_TEST_ETCDCTL` to absolute paths for etcd and etcdctl 3.7.5.
Use a fresh disposable `TMPDIR` with anonymous temporary file support
and at least 2 GiB free.

```sh
cargo test --offline --locked --bin forge-service -- nearby rotation:: catalog::routing
cargo test --offline --locked --test quorum_pool -- nearby_roles
cargo test --offline --locked --test quorum_pool -- --ignored --test-threads=1 nearby
```

The first checks exercise rotation across 216 health and preference
combinations, malformed settings and pinned route changes. In the live
trials, check per-owner counters for a plain router, a preferred router
and pool, verify exact reads after an owner stops and require a new
identity at the same address to lose the old preference. Both profiles
passed on ARM64 Linux with three local voters. These runs exercise
routing within one guest. Repeat on independent hosts before attributing
savings to inter-zone traffic.

## Scratch lease turnover

From `native/service` on Linux, run the immediate reopen tests alongside
parallel process launches.

```sh
cargo test --locked --offline --bin forge-service -- --test-threads=8 \
  frontend::cluster::catalog::pool::scratch::tests:: limits_cover_live_spools \
  frontend::cluster::catalog::pool::process::handoff_tests::
```

A concurrent process launch can briefly inherit an open file description.
An Ubuntu run at `96d8fb56` reported a busy worker slot immediately after
the test dropped its lease. At `07639895`, the valid worker pin check
also failed on Ubuntu. Its assertion discarded the error. Neither run
identified a holder. Startup probes both worker slots, so run the whole
scratch fixture in a bounded process for each case.

Exercise the lifetime deterministically by keeping a lease descriptor open
in a child. Malformed pins must fail validation even under contention.
The valid ticket must report a busy slot while the child holds it and
succeed on the first attempt after the child exits. A timeout, a
missing completion marker or any failed first lock attempt after release
fails the check. Production lock behavior is unchanged.

## Shared fixed-roster large catalog

For opt-in [owner verification](LARGE_TEAM.md#verify-action-dependencies-without-changing-data-transfers)
on Linux, use the service tests below from `native/service`. Supply
trusted absolute paths to etcd and etcdctl 3.7.5 in `FORGE_TEST_ETCD`
and `FORGE_TEST_ETCDCTL`. Set `TMPDIR` to a fresh disposable filesystem
with anonymous temporary file support and at least 2 GiB free.

```sh
cargo test --locked --offline --example verify-load
cargo test --locked --offline --bin forge-service -- large_proof_race catalog::large:: catalog::pool::tests shared_large_read large_actions
cargo test --locked --offline --test quorum_pool -- --ignored --test-threads=1 large_action_proof invalid_transitions_preserve_large_catalog_and_scratch
```

Verify an exact hit during owner loss, continued publication refusal under
the original three-owner policy, a failed startup probe and no stale hit
after CONFIG changes. For traffic and CPU, follow the [paired large action
replay](../native/service/examples/verify-load/SHARED_LARGE.md).
Keep packet accounting separate from logical data volume, CPU time and
physical disk reads.

Run the [shared large Bazel trial](../test/try-forge/large-team/README.md)
on a disposable Debian or compatible ARM64 Linux guest. It requires Bazel
7.6.1, etcd and etcdctl 3.7.5, a Rust compiler with edition 2024 support,
and an ext4 test volume with at least 3 GiB free. Set `BAZEL`, `RUSTC`,
`ETCD` and `ETCDCTL` to absolute paths for those versions. From the
repository root, build the service and matching audit tool, then pass their
absolute paths to the test:

```sh
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
  --bin forge-service --example quorum-audit
TMPDIR=/path/to/disposable-ext4 bash test/try-forge/large-team/run.sh \
  "$PWD/native/service/target/release/forge-service" "$BAZEL" "$RUSTC" \
  "$ETCD" "$ETCDCTL" "$PWD/native/service/target/release/examples/quorum-audit"
```

The Debian ARM64 Linux trial passed with three live etcd voters, three large
owners and two routers. A cold Bazel build uploaded a 128 MiB file and a
31-byte companion through router A. Four later builds each recorded exactly
one remote hit, zero local executions and matching output digests: one through
router B, one through router A with owner port 19101 stopped, and one through
each router after all three owner stores strictly reopened and both routers
restarted against the same catalog. The voters were not restarted. The Rust
audit checked the action closure, output receipts, complete inventories at
one catalog cut, and zero repair debt.

This was one VM with one ext4 volume on one physical host. The stopped-owner
case tested reads after upload, not a degraded write. The trial did not test
pool orchestration, direct replica readback, growth, owner replacement or
volume changes. Keep the original voter and owner volumes for strict
reopen. This evidence does not
establish independent-host availability.

### Live shared-large growth and refusal gates

These Linux integration tests start three real voters. Set `FORGE_TEST_ETCD` and `FORGE_TEST_ETCDCTL` to trusted absolute
paths, and use a fresh disposable Linux `TMPDIR` for each command. The growth
and abort tests require `O_TMPFILE` support; growth needs at least 1 GiB free,
abort at least 768 MiB, and refusal at least 1 GiB. Run one test at a time.

```sh
FORGE_TEST_ETCD=/absolute/path/etcd FORGE_TEST_ETCDCTL=/absolute/path/etcdctl \
TMPDIR=/path/to/disposable-linux-volume cargo test --locked --offline \
  --manifest-path native/service/Cargo.toml --test quorum_large_growth -- \
  --ignored --exact large_append_preserves_prepared_writes_and_cold_cross_router_reads --test-threads=1

FORGE_TEST_ETCD=/absolute/path/etcd FORGE_TEST_ETCDCTL=/absolute/path/etcdctl \
TMPDIR=/path/to/disposable-linux-volume cargo test --locked --offline \
  --manifest-path native/service/Cargo.toml --test quorum_large_abort -- \
  --ignored --exact failed_large_append_aborts_exact_claim_and_retries_on_fresh_pins --test-threads=1

FORGE_TEST_ETCD=/absolute/path/etcd FORGE_TEST_ETCDCTL=/absolute/path/etcdctl \
TMPDIR=/path/to/disposable-linux-volume cargo test --locked --offline \
  --manifest-path native/service/Cargo.toml --test quorum_large_refuse_growth -- \
  --ignored --exact shared_large_growth_refusals_preserve_the_exact_catalog --test-threads=1
```

The growth case checks writes during a prepared append and while a destination
copy is held, exact catalog and owner observations after resume, and cold
reads through restarted routers. The abort case kills a destination during
copy, checks the exact pending claim and unchanged data, explicitly aborts
that revision, and retries against fresh owner pins. The refusal case checks
that an ordinary owner, a busy scratch directory, and existing repair debt
each refuse the relevant transition without changing the catalog. It also
checks the still-active router remains usable. These tests exercise one-host
loopback voters and owners. They do not establish behavior across independent
hosts or sustained capacity and throughput.

### Expand a large team across guest disks

Follow the [twelve-guest large trial](../test/guest/quorum-growth/vm/dual/large/README.md).
Use the opt-in guest build for the fixed topology. This trial starts two
pool guests, one control guest, three voters and six owners. It writes
during prepare, activates the new triple and shuts the entire lab down
before strict reopen. Require all 12 direct reads in each phase, the same
committed CONFIG and revision on reboot, four objects and zero repairs.
The negative fixtures exercise the launcher, staged executables, output
capture and transcripts. Run them from the checkout root.

```sh
(
  set -e
  cd test/guest/quorum-growth/vm/dual
  sh tests/disk-loss.sh
  sh tests/live-loss.sh
  bash tests/large-launch.sh
  bash tests/large-transcripts.sh
  bash tests/pool-capture.sh
  bash tests/stage-tools.sh
)
```

An ARM64 trial verified 100,664,178 bytes directly on assigned owners in
each phase at committed revision 10. The disks were virtual volumes on
one machine. This test covers a clean restart.

To lose a volume, run the [third boot on a blank disk](../test/guest/quorum-growth/vm/dual/large/README.md#replace-a-missing-disk-after-cold-restart).
Require nine direct reads and ten results across two routers before
starting the new owner. Require all twelve copies after replacement.
This passed at revision 13 on one host.

Use a fresh stage for the [live stop between the action hit and the downloads](../test/guest/quorum-growth/vm/dual/large/README.md#hold-a-router-connection-across-live-owner-loss).
At revision 10 the host stopped guest 5 after the warm report and a
router A witness of at least 1 MiB returned by owner 4. The same client
connection then read the 16,777,253-byte file and the 97-byte sidecar.
The ten routed results and nine surviving direct copies matched.
The third boot took 16.170 s including startup and shutdown on one ARM64
Mac. This duration does not measure failover latency.

Two earlier attempts stopped before the cut. The first had no routed
payload witness. The second buffered the held client's warm rows until
exit. Require the real launcher capture test as well as the shell
transcript cases. This trial stopped the owner between calls.

### Rejoin during an upload and repair trial

Follow the [same-disk live repair procedure](../test/guest/quorum-growth/vm/dual/large/README.md#rejoin-the-original-owner-during-live-repair).
From the repository root, run the transcript checks on the resulting
stage, then exercise the capture budget in the guest's BusyBox shell.

```sh
dual=test/guest/quorum-growth/vm/dual
bash "$dual/tests/repair-transcripts.sh" "$SCRATCH/live-repair"
sh "$dual/tests/pool-capture.sh"
```

On one ARM64 Mac, fresh and strict reopen verified all 12 copies in
23.027 and 15.538 seconds. The third boot took 18.829 seconds. During
that phase the host stopped owner 4 after the two client streams each
received a prefix. The connected routers completed the reads and
returned the original action during the outage. One 16,777,253-byte
upload succeeded on owners 5 and 6 with one matching repair ticket.
Owner 4 returned on its original volume with a different boot ID.
Both routers then verified the action again. Generation 2 and CONFIG
revision 10 stayed fixed. The host recorded the outstanding repair at
11.741 seconds and the completion marker at 15.159 seconds. These
timestamps include polling and restart coordination.

An earlier attempt exited 153 after repair. The capture shell imposed
an 8 KiB file limit on a 16 KiB report. The isolated BusyBox fixture
reproduced the failure and passed after the launcher derived the limit
from the declared byte budget. The verifier rejected 32 altered
transcripts. The held reads prove continuity of public responses.
A router may already have staged the owner payload before the cut.
Independent hardware and sustained concurrent builds remain open.

### Bazel during live repair

Run the [offline Bazel procedure](../test/guest/quorum-growth/vm/dual/large/BAZEL_RECOVERY.md).
Check the stage validator, guest controller and saved report parser separately.

```sh
dual=test/guest/quorum-growth/vm/dual
bash "$dual/tests/bazel-stage.sh"
bash "$dual/tests/bazel-stage-host.sh" "$KIT_BIN"
bash "$dual/tests/bazel-repair-shell.sh"
bash "$dual/tests/bazel-repair-transcripts.sh"
```

A first twelve-guest run completed fresh startup and cold reopen but the
launcher misread the two spaces before each file name in a checksum
manifest. It refused to start the third phase. A fresh run after the
parser fix took 28.264, 15.178 and 35.441 seconds for the three phases
on one ARM64 Mac. At 19.815 seconds into phase three the host stopped
guest 5. It waited until 26.422 seconds to restart it. During that gap,
Bazel 7.6.1 retrieved the expected 16,777,253 bytes from router A in a
clean output base. It reported one remote hit and no local execution.
Router B served the same hit before the stop and after repair.
Uploads were disabled on all three reads. A second run with the shared
Rust fixture generator and exact native runtime pins passed in 21.956,
16.421 and 40.373 seconds. The stop and restart were 6.352 seconds apart,
including the time spent on the outage probes.

The two held client reads finished. A separate upload went to two
survivors with one outstanding repair. After the original disk returned,
the catalog showed seven objects, two actions and zero repairs at the
same generation and placement revision. The Bazel result covers a warmed
hit during the outage.

### Recover a large owner volume

Run [the real-voter replacement checks](QUORUM_REPLACE.md#exercise-original-and-appended-slots)
for both an original and an appended owner. Confirm that each test runs
and that it rejects the retired volume. The copy worker and the routers
need distinct scratch directories. These are Linux loopback checks.

Run the focused copy tests before the real-voter trial.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --bin forge-service rebuild_large::tests
```

Require a complete verified read after another worker fills the missing
copy. Check that a permanent staging refusal, a different capacity error
and a failed final status all stop the worker without a second upload. For a timing check,
repeat the original-slot trial five times on each of two simultaneous
Linux guests with separate stores. On one ARM64 host, three of five runs
of the original worker on one guest failed with busy upload staging under
competing load. With bounded readback both guests passed all five trials.
This sample exercises the race and gives no fleet failure rate.

The focused worker test uses six local owner stores and a test catalog.
It holds 65 repair records for a mismatched owner across two scan pages.
All 65 must remain pending, the retired disk must receive no writes and
the other group must complete its repair. Run from the repository root.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --bin forge-service wrong_pin_skips_next_page_before_pacing_and_healthy_group_retires
```

### Check a silent owner during sealed upload

Run these focused tests from the repository root. The HTTP/2 fixture
checks silence after handoff of request DATA to local transport. It also
checks refusal on explicit wire deadlines, data-loss replies and missing
terminal status after response headers. The publication test requires two
exact acknowledgements and a repair obligation and refuses silence during
a prepared placement.

```sh
cargo test --offline --locked --jobs 1 --manifest-path native/service/Cargo.toml \
  --bin forge-service sealed_replay_omits_only_local_silence_before_response
cargo test --offline --locked --jobs 1 --manifest-path native/service/Cargo.toml \
  --bin forge-service shared_sealed_silence_requires_two_commits_and_the_active_route
```

On a checkout that includes the gated HTTP/2 regression, run the extra
check below. The same explicit refusal blocks publication when delivered
to the upload task in time and permits the one-owner omission when held
below the decoder until the deadline. The two exact sibling
acknowledgements are fixture inputs.

```sh
cargo test --offline --locked --jobs 1 --manifest-path native/service/Cargo.toml \
  --bin forge-service observed_sealed_refusal_wins_and_undelivered_refusal_is_silent
```

Separately, run the real-voter recovery fixture on Linux. Set
`FORGE_TEST_ETCD` and `FORGE_TEST_ETCDCTL` to trusted absolute binary
paths. Use disposable scratch via `TMPDIR` with support for unnamed
temporary files and at least 1 GiB free. This fixture stops two owners and
requires refusal without a catalog change. It restores one owner, checks
the degraded receipt through router restart, then strictly reopens the
original missing owner and verifies three exact copies, repair ticket
retirement and action publication.

```sh
FORGE_TEST_QUORUM_LARGE_LOSS=1 \
  cargo test --offline --locked --jobs 1 --manifest-path native/service/Cargo.toml \
  --test quorum_large_loss -- --ignored --exact large_receipt_survives_router_restart_and_repairs_original_owner
```

Run the connected-owner case with the same environment. Two routers
share the same three real voters and pinned owners. The fixture drains
the original request at a proxy and withholds its reply. Both routers
can schedule repair. Hold **all** repair attempts until the two surviving
copies, one exact ticket and the opposite-router read are verified.
Holding only the first repair allowed the second router to finish before
the negative status check in an earlier trial. Release the gate, then
require exact bytes at the original pin and a successful action hit.
The fixture exercises loss of the reply after the complete body. It
does not qualify a network partition in the middle of an upload.

```sh
FORGE_TEST_QUORUM_LARGE_LOSS=1 \
  cargo test --offline --locked --jobs 1 --manifest-path native/service/Cargo.toml \
  --test quorum_large_loss -- --ignored --exact silent_owner::connected_silent_large_owner_gets_ticket_then_repairs_same_pin
```

Also check the download boundary in the shared large router. After all
16 MiB + 37 payload bytes have reached scratch, cut the owner connection
before the terminal status. The public call must remain pending through
the cut and until fallback verification. An intact fallback returns the
exact file and final status. Without one, the caller must see no bytes,
and known corruption must win over a later outage.

```sh
cargo test --offline --locked --jobs 1 --manifest-path native/service/Cargo.toml \
  --bin forge-service shared_large_read::disconnect::
```

### Stop a storage owner between lookup and download

Repeat the [shared large-file test in deferred mode](../test/try-forge/large-team/README.md#deferred-download-after-an-action-hit).
On the same ARM64 setup, the relay saw a successful ActionResult with
both output digests and the local gate held the consumer. Owner 19101
then stopped before either file was requested. The consumer verified
the lengths and SHA-256 digests of both downloads. The execution log
showed one remote hit, one local gate and one local consumer.

A fresh build hit after the original disk rejoined. Each of the two
routers also served a hit after strict reopen. The routed checks do not
identify which copy supplied the bytes. No writes took place during
the outage and all receipts were already present. Zero repair debt in
this trial means no repair was needed.

### Check large action dependencies on their owners

Run these focused checks in the same disposable Linux environment from
`native/service`. The process tests exercise separate owner and router
processes and deliberately corrupt bytes on disposable owner volumes.

```sh
cargo test --locked --offline --bin forge-service -- local_verify:: large_lookup_tests::
cargo test --locked --offline --test large_cluster -- --include-ignored --test-threads=1 local_hit:: owner_local:: profile_growth::
```

Check that fresh setup and live append refuse a responding owner without
support. On strict reopen, a single disconnected owner can be absent.
Require a fresh check of file and directory dependencies, including after
corruption and with RAM enabled. A lost or mismatched verification reply
must never establish a hit. Publication still needs all three copies.
Use the [paired workload](VERIFY_LOAD.md#large-action-lookup) for traffic
counts, and the [rollout guide](LARGE_ROUTER.md#opt-in-to-action-dependency-verification)
to return to streamed checks.

## Persistent launcher with a real client

On Linux, run the documented launch, seed, warm hit and digest lookup
against the small bundle fixture. The command also checks a local rebuild
after stopping the launcher and closing its listeners.
See the [test prerequisites](../test/try-forge/README.md).

```sh
sh test/try-forge/smoke.sh --real-quickstart /absolute/path/to/bazel
```

Reproduce with a cacheable target using the
[persistent cache commands](FIRST_BUILD.md#use-a-persistent-cache).
Check the output bytes and Bazel execution log from each fresh output
base. For the port rehearsal, reserve 19092 with another local listener
before the first launch. Verify that the launcher fails and leaves the
chosen root absent. Release the port and retry the same command.

A source build at `0de66be7` ran on one ARM64 Linux guest with Bazel
7.6.1. The service launched from outside the checkout without Bazel
on the launcher's PATH. The busy-port check passed. A single genrule
executed on the first build. Both the warm build and the one after
strict reopen fetched the same 26-byte output from the remote cache.
The dashboard showed three copies and a 33,554,432-byte RAM budget
on both starts. Both graceful stops released all five listeners.
Creation rejected existing roots, and resume refused a missing root
and an incomplete set of stores without initializing them.

This small trial checks setup and reuse. For the separate case of a
hit after the second verified read, run the process test. It checks
router counters, owner requests, and cold RAM after strict reopen.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test local_cluster -- ram::two_ack_second_hit_ram_starts_cold_after_strict_reopen \
  config::fresh_claim_survives_port_conflict_and_never_accepts_an_existing_root
```

## Linux restart fixtures

Use an isolated test host with procfs and free loopback ports. Selected
restart tests in `large_cluster` and `live_growth` reserve ports outside
the ephemeral range before first launch. Inside each test binary a port
is issued only once, including intervals when the real service is down.
Unrelated programs that bind an explicit port can still interfere. The
tests retain their original time bounds and fail on startup errors.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test large_cluster --test live_growth
```

## Rust workspace with an owner offline

Run [`./try-forge --rust-workspace`](FIRST_BUILD.md#build-three-rust-tools)
and `sh test/try-forge/smoke.sh` on Linux. The former builds the service
and the example in release mode. The latter checks argument handling
with local test doubles. To exercise existing binaries, run the example
directly from the repository root with the standalone Bazel path in
`BAZEL` and the build output directory in `BIN`.

```sh
"$BIN/examples/bazel-evidence" workspace "$BIN/forge-service" "$BAZEL" \
  "$(rustc --print sysroot)/bin/rustc" test/team-workspace/run.sh
```

Run `bash test/team-workspace/test-diagnostics.sh` to check the failure
report with offline doubles. In managed runs the runner reports the
failed phase, exit status and remaining scratch KiB. It prints at most
eight recognized fragments from the last 8 KiB of the Bazel log. This
preserves diagnostic evidence before the managed scratch tree disappears.
The standalone runner keeps full logs locally. CI also reports free space
before replay and disables incremental Rust compilation on clean runners.
Reused targets and all test and replay commands stay enabled.

One ARM64 Linux guest on ext4 ran the example with Bazel 7.6.1 and a
native Rust compiler. With one owner offline throughout, the four
fresh output bases recorded 0, 13, 11 and 13 remote hits out of 13.
The original owner reopened at the pinned identity, 45 repairs drained
and 39 direct reads verified the final outputs. The repair count depends
on toolchain and output contents. Require nonzero debt followed by zero.
During the 20-second drain check, a busy read-only sample can leave
one interval unobserved. Only exit 1 with empty standard output and
the exact action-store busy message qualifies. Retain the failed
sample's logs and wait at least 1.1 seconds before sampling again.
A busy reply never proves zero debt. Malformed responses, additional
diagnostics and cleanup failures fail the drill. The repair and build
commands are never replayed by this check.
This is a local action store with two required writes to a three-owner
group. The [team fixture](../test/team-workspace/README.md) can instead
use a running, disposable shared endpoint. It retains the output bases
and raw logs for independent rechecking.

## Deferred Bazel downloads

A cache miss while looking up an action can lead to local execution.
Once Bazel accepts the result, a later failed download can stop the build.
Run the opt-in Linux test with absolute paths to trusted local standalone
Bazel 7.6.1 and etcd and etcdctl 3.7.5. The test uses ephemeral loopback
listeners and a separate disposable cluster. Reserve executable scratch.

```sh
FORGE_TEST_BAZEL="$BAZEL" FORGE_TEST_ETCD="$ETCD" FORGE_TEST_ETCDCTL="$ETCDCTL" \
  cargo test --locked --manifest-path native/service/Cargo.toml \
  --test quorum_pool -- --ignored --exact bazel_deferred_owner_loss --nocapture
```

The first build seeds 16 distinct outputs. A new output base requests
`--remote_download_outputs=minimal` with uploads disabled. A bounded
loopback observer sees all 16 matching ActionResults before a local
consumer can run. Any early output read invalidates the experiment.
Stop one owner, then release the consumer. Require all 16 downloads,
verified materialized output, successful Bazel exit and direct verification
of the original owner after strict reopen. Both router workers have RAM
caching disabled. This passed in an ARM64 Linux guest. The test covers
loss after a hit and before download, leaving the other two copies
available. It does not exercise a partial stream or a simultaneous second
failure.

## Persistent team service

The [standard installed team](TEAM_CACHE.md#start-from-source) uses three
voters, two router workers, one shared listener, one or two triples of
storage owners and a two-acknowledgement catalog. Run the [Bazel rehearsal](TEAM_ACCEPTANCE.md)
in a disposable environment. Also run the following from a Linux checkout
with the locked dependencies cached. The final drill requires absolute paths
in `FORGE_TEST_ETCD` and `FORGE_TEST_ETCDCTL` to etcd and etcdctl 3.7.5.

```sh
sh test/try-forge/smoke.sh
bash deploy/team/test-kit.sh
sh test/team-entry/smoke.sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test quorum_pool --test quorum_capacity --test quorum_burst
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test quorum_pool -- --ignored --exact \
  quorum_pool_rolling_loss_preserves_the_listener_and_exact_receipts
```

### Standard three-ack pool

Run on Linux with cached dependencies. The ignored test requires trusted
etcd and etcdctl 3.7.5 binaries at the absolute paths in `FORGE_TEST_ETCD`
and `FORGE_TEST_ETCDCTL`.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --features guest-lab --bin forge-service --test quorum_pool --test quorum_cli_lab -- \
  catalog::pool strict_pool_checks_enrollment guest_pool_keeps
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test quorum_pool -- --ignored --exact strict::three_acks_survive_worker_loss_and_cold_reopen
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test quorum_pool -- --test-threads=2
```

Check a published action and all three copies with router RAM disabled.
Stop the last owner, then a worker. Require verified hits at the original
address and `UNAVAILABLE` on new batch, action and ByteStream writes.
Check that both surviving owners received the new payloads but the raw
voter rows stayed unchanged. Refuse a two-ack restart, reopen the same
stores and pins, and recheck the routed misses before retrying. Verify all
nine final copies directly. Voters stay up throughout this loopback test.

In one ARM64 Linux guest with etcd 3.7.5, the strict scenario, the 20
non-ignored `quorum_pool` tests and the two-ack rolling loss drill above
passed with the default build features. The default suite skipped 53
opt-in cases, including both drills run separately. The strict test stopped
the pool before reopening the original owner stores. Live owner rejoin,
permanent disk loss, independent host failures and cost per successful
build under load remain unverified.

### Publish a build result during an owner outage

Run the two Linux checks with the locked Cargo inputs and trusted etcd
and etcdctl 3.7.5 binaries. For the ignored test, allow 768 MiB of private
scratch in `TMPDIR` and set `FORGE_TEST_ETCD` and `FORGE_TEST_ETCDCTL`
to absolute paths.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --features guest-lab --bin forge-service --test quorum_pool -- \
  degraded_action degraded_roles catalog::operations::debt
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --features guest-lab --test quorum_pool -- --ignored --test-threads=1 \
  large_action_proof::
```

Check strict refusal, one-owner admission and refusal on a second loss.
The real voter test verifies the immutable receipt and renewed ticket,
then reads the repaired owner directly. Other cases cover late stream
failure, different missing owners across groups, growth and rebuild
fences, changed quota and a lost transaction reply.

The three-voter pool test requires refusal from a strict pool, then
reopens the same address with the option enabled. With one owner still
down it verifies an update through the surviving worker, then another
through a replacement worker, each isolated from its peer. Check the
original immutable receipt, the new action revisions and a renewed
ticket under the unchanged placement.

For a full build, follow the [installed large team prerequisites](#installed-large-team)
including the pinned state mount, using a fresh account. Also leave port
19007 unused. The script installs the seed, stops owner 2 and starts a
separate [opted-in router](LARGE_TEAM.md#opt-in-to-action-publication-with-one-owner-unavailable).
The installed pool stays strict.

```sh
test/team-cache/large-degraded-action.sh --disposable-user "$BAZEL" "$QUORUM_AUDIT" "$EVIDENCE_PARENT"
```

On ARM64 Linux with separate ext4 system and state volumes, Bazel 7.6.1
published one new action with a 16,777,222-byte artifact and a 22-byte log.
The artifact ticket was renewed after the CAS receipt and before the
action. Three fresh output bases produced upload-disabled remote hits
with matching bytes and no local execution. The first used the original
pool during the outage. The second ran after repair with only the
recovered owner serving. The last followed a full service restart with
unchanged receipt and action inventories and zero debt. This tests one
host with an orderly owner stop. It does not measure physical device loss
or the cost of a prolonged outage.

### Installed large team

Run these on disposable, unprivileged Linux accounts with a working
systemd user manager, etcd and etcdctl 3.7.5 in `~/.local/bin`, the
locked Cargo inputs and a native Rust toolchain. Set `BAZEL` to standalone
Bazel 7.6.1 and `EVIDENCE_PARENT` to a private directory. Use a fresh account
per trial. Keep an absolute `CARGO_TARGET_DIR` across all starts in a run.
To prebuild the auditor and the same service target the installer uses:

```sh
export CARGO_TARGET_DIR=/absolute/path/to/reused-target
checkout_host=$(rustc -vV | sed -n 's/^host: //p')
cargo build --offline --locked --release --jobs 1 --target "$checkout_host" \
  --manifest-path native/service/Cargo.toml --example quorum-audit &&
cargo build --offline --locked --release --jobs 1 --target "$checkout_host" \
  --manifest-path native/service/Cargo.toml --bin forge-service
QUORUM_AUDIT="$CARGO_TARGET_DIR/$checkout_host/release/examples/quorum-audit"
```

Use absolute paths for all three script arguments. After prebuilding,
leave at least 3 GiB free for the basic and repair runs or 4 GiB for the
append run on each filesystem containing the login home or the evidence
directory. Use matching append-capable sources for the append run.

The replacement and degraded-action drills each require 4 GiB free on each filesystem holding
the home, state and evidence. First [pin a dedicated data mount](TEAM_CACHE.md#require-an-installed-data-mount)
on the new account. Leave it mounted throughout the trial. The replacement
script moves a stopped store aside on the same filesystem and keeps the original
for comparison. Do not run it on an existing installation.

```sh
test/team-cache/large.sh --disposable-user "$BAZEL" "$QUORUM_AUDIT" "$EVIDENCE_PARENT"
test/team-cache/large.sh --disposable-user "$BAZEL" "$QUORUM_AUDIT" "$EVIDENCE_PARENT" --repair
test/team-cache/large-growth.sh --disposable-user "$BAZEL" "$QUORUM_AUDIT" "$EVIDENCE_PARENT"
test/team-cache/large-replacement.sh --disposable-user "$BAZEL" "$QUORUM_AUDIT" "$EVIDENCE_PARENT"
```

The drills check exact Bazel outputs, pinned placement and strict reopen.
The repair run checks acknowledged data and retirement of repair debt.
The append run checks migration to newly assigned owners, listener
continuity and six-owner cold restart. These are separate one-host tests.
The large installation has no stopped-copy or restore workflow.

The [installed replacement drill](TEAM_CACHE.md#replace-a-lost-installed-large-owner)
checks rollback before selection and rebuild on a new pin. Stop both
survivors and require a remote hit with exact outputs through a separate
router with RAM caching disabled. Then stop the installation, verify
that all listeners have closed and start the team from source again.
Require seven new systemd invocations, the committed pins and catalog,
another exact remote hit and identical receipt and action inventories.
Compare the saved original store and bootstrap checksums. This passed
on ARM64 Linux with separate ext4 system and state volumes. It exercises
loss of one owner directory with the voter state intact.

On ARM64 Linux with a real systemd user manager and ext4, the repair
and append drills passed in separate guests. After repair the matching
action went from one local execution to one remote hit. The growth run
moved all four receipts (134,218,522 logical bytes). After a full stop
and restart, generation two reported four objects, one action and zero
repairs. Each appended owner served the expected output in isolation.
Build the auditor and service separately as above. Cargo can produce a
different binary when building an example in the same invocation.
Compare the installed executable with the final service target.

For the [mount rehearsal](TEAM_CACHE.md#require-an-installed-data-mount),
use a separate disposable volume and record the bootstrap checksum and
the device and inode of all three payload and index pairs. After a clean
stop, unmount the volume. Check that the launcher and direct owner and
voter unit starts refuse service and leave the underlying directory
empty. Remount the volume. Preserve the original marker while testing a
different valid UUID, and require both units to refuse it. Restore the
original marker before restarting. Check the original bootstrap,
membership and all six file identities. This passed on a third guest.
This check covers a missing or incorrect mount during startup. It does
not simulate the machine losing power during a write.

### Successive worker failures at the readiness boundary

In the same disposable environment with both voter binaries set, run

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service handoff_tests
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test quorum_pool -- --ignored --exact \
  quorum_pool_keeps_replacement_when_sibling_dies_before_readiness_is_consumed
```

The child-pipe tests cover each slot order. Check both the queued
announcement and the case where neither worker is ready. The real voter
test pauses the supervisor after a new worker inherits the listener,
holds the original worker stopped and requires a fresh connection to get
the correct bytes. Kill the original worker before the supervisor can
consume the announcement. The serving worker must survive resumption.
Require the same connection to work again, a new worker on the original
listener, a fresh upload and exact readback. Verify that both remaining
children exit during shutdown.

Before the fix, the replacement served the expected bytes and then
exited when the supervisor resumed. The supervisor treated the sibling
failure as a failed restart. Both tests passed on ARM64 Linux after the
supervisor checked both workers and restarted the failed slot. An
independent rolling-loss drill also passed eight consecutive runs. These
checks require a surviving ready worker. They cannot preserve a connection
on an exiting process.

### Stopped team recovery and warm reads

On Linux use the [team helper](TEAM_CACHE.md) and disposable synthetic state.
The CLI fixtures require a private filesystem with advisory locks and
no-replace rename support.

```sh
bash deploy/team/test-kit.sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --bin forge-service team_copy::
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --test team_copy
```

Check successful copies and refusals. The tests compare three- and
six-owner trees, including binary data, empty directories, a sparse
payload and per-owner options. They exercise an oversized sparse tree,
interrupt both capture and restore, force a file-size error, hold
installation locks, change the expected bytes and attempt to reuse
existing destinations. An incomplete output must never replace a
recovery point. Verify the original tree again after failure.

For the installed run, follow [capture, verify and restore](TEAM_RESTORE.md).
Check that an active role prevents capture. Reopen the new root with the
original bootstrap, compare status, and verify outputs at every required
owner. Preserve the receipt outside the copy. For compatibility checks
use the [upgrade matrix](TEAM_UPGRADE.md). Run the [two-group RAM test](ROUTER_RAM.md#shared-listener-pool-acceptance)
with three local voters. Verify owner RPC counts, eviction and cold
reads after both workers restart. Use the
[standard team recovery rehearsal](TEAM_RECOVERY_REHEARSAL.md) for
the installed A-to-B-to-A exchange and separate earlier-cut restore.

```sh
bash test/team-cache/test-recovery-check.sh
```

The portable controls check bundle and transcript refusal logic. The
guide gives the separate installed ARM64 and x86-64 run.

### Installed service and cold reboot

The [entrypoint suite](../test/team-entry/README.md) exercises fresh
enrollment, partial failure, repeated start, stale pool status and stop
using local fixtures. Run it as a regular Linux user. Its mount policy
cases simulate missing or replaced storage during installer startup.
Qualification of the actual mount and direct user-unit refusal requires
a separate Linux guest trial.

In a separate ARM64 Linux guest, the [source installer](TEAM_CACHE.md#start-from-source)
at `4a66bff0` built the locked service with native Rust and started the
actual user units. The first three-owner phase of the [Bazel rehearsal](TEAM_ACCEPTANCE.md)
produced six cold executions and six verified warm hits. Repeating
`./team-cache start` kept the same pool invocation. After `./team-cache stop`
the pool, both targets, three voters and all six owner units were inactive.
A new kernel boot with the same ext4 home, a fresh build target and fresh
Bazel output bases produced the same executable and bootstrap hashes and
six verified cache hits. This run covered orderly shutdown and the initial
three owners. The live growth trial below used a separate harness.

The installed trial at `f4d0bc0d` ran the complete walkthrough using the
systemd user manager and the source entrypoint. Each boot built the locked
ARM64 service and Bazel verifier offline. The worker restart retained the
same supervisor and surviving worker. With one owner and one voter down,
one edit yielded four hits and two local executions. Its replay yielded
six hits. All four pending repairs drained. The same pool invocation
served the append from three to six owners and a repeated start. A fresh
boot on the same ext4 home reopened generation 2 with six healthy owners
and zero pending repairs. A new output base recovered six byte-exact hits.
Stopping just the pool made `status` fail while still printing complete
backend observations. The final stop left all twelve units inactive.

The optional retirement check failed initially while locating a verifier
build output. It had issued no mutation. After correcting the local test
harness and rebooting the same image, retiring one action reduced the
count from eight to seven and the charge by 317 bytes. All 22 receipts
remained. Those counts describe this run. Use the actual inventory and
charges when repeating the exercise.

### Shared endpoint and storage recovery

In an ARM64 Linux guest with persistent ext4 storage, three etcd 3.7.5
voters and a real Bazel 7.6.1 client, a cold build at `5ad41e55` completed
locally at three jobs but reported failed uploads. A second run recorded
six metadata admission refusals and committed only two actions. Reducing
the workload to one job let all six publish. That control did not qualify
the three-job workload.

With the [bounded transaction queue](QUORUM.md#publication-and-limits)
at `73276f3d`, two three-job trials completed the following checks. Each ran
the kit's role commands as an unprivileged user. Each build used a fresh
output base. Every hit-only build disabled uploads and the verifier compared
the six output files to the expected bytes. The harness treated any cache
upload or fallback warning as a failure even when the build succeeded.

| Step | Expected and observed in both runs |
| --- | --- |
| Cold, then warm | Six local executions, then six remote hits. |
| Kill one pool worker between builds | A replacement started. The next build used the same endpoint and had six hits. |
| Stop one owner | Six hits. The second trial also stopped one voter until after the degraded edit. Capacity showed an incomplete sample. |
| Edit one input, then replay | Four hits and two local executions. The comparison identified the changed input. The next build had six hits. |
| Return the original storage | Four catalog repair tickets drained to zero. |
| Prepare another triple, then activate it | Six hits while prepared and six after activation. The two runs moved eight and nine objects respectively out of 22. |
| Stop and reopen all services | Six hits at the original address. The catalog reported generation 2, 22 receipts, eight actions and no pending repairs. |

A repeat with the optimized binaries from `556bcd6c` reproduced the
simultaneous outage and all six-hit checks, moved ten of 22 objects and
reopened with the same final counts. Its real three-voter worker test
also verified recovery on the original listener.

This covers worker loss between builds. It does not establish uninterrupted
RPCs, an edit overlapping the copy loop, a supervisor or host failure, or
device-level performance. The three guest runs invoked the role commands
directly. Keep those results separate from the installed service test. Consult the
[production gates](PRODUCTION.md#evidence-required-before-release) before rollout.

## Independent host preflight

Start with the [three-host proposal](../test/replicated/three-host.plan).
This example assumes one **standard** triple, two standalone routers and three
etcd voters. The first address is a stable client endpoint. Each router
has a different client-facing address. Each storage host has a separate
backend address for its owner and voter, with a private volume for each.
Losing host A would leave one router, two voters and two owners. The
proposal assumes the client endpoint survives. No failover was measured.
A single machine with several addresses and invented labels can pass the
plan check. Verify the physical inventory separately before allocating hosts.

Run from the repository root with Rust 1.89 or later. These commands read
the proposal and exercise the guest module’s address selection functions
offline. They never open a listener, start the service or inspect a disk.

```sh
sh test/replicated/test-preflight.sh
work=$(mktemp -d)
rustc --edition 2024 -D warnings test/replicated/preflight.rs -o "$work/preflight"
plan=test/replicated/three-host.plan
"$work/preflight" --plan-only <"$plan"
"$work/preflight" --runtime <"$plan"
```

Of the two modes only `--plan-only` should exit 0. **Expect exit 1** from `--runtime` and
two refusals. Ordinary commands select loopback. Even with matching guest
ports, all six member addresses differ. An invalid plan, usage error or
unexpected resolver behavior exits 2. The [fixtures](../test/replicated/test-preflight.sh)
check exit codes and diagnostics, including a second plan with team ports.
The Linux `guest-tools` job runs this check on a full verification.

Keep the exact ten rows and field order, single spaces, final LF and
4,096-byte limit. The header fixes three payload acknowledgements and a
two-voter majority. Give each router, owner and voter its physical host ID,
failure domain and private IPv4 socket. Voters add a peer port on the same
IP. Owners and voters end with `durable` and a unique volume ID. Use short
lowercase labels starting with a letter, then letters, digits or hyphens,
up to 63 characters. The checker allows colocation across roles. It rejects
repeated hosts or failure domains within a role, conflicting identities,
shared volumes and overlapping client and storage addresses. Owner and
voter client ports must be globally distinct and disjoint from both router
ports because the bootstrap identifies locations by port alone.

### Software blockers

| Boundary | What the checkout supports |
| --- | --- |
| Client to router | [Standalone](../native/service/src/frontend/cluster/catalog.rs) and [pooled](../native/service/src/frontend/cluster/catalog/pool.rs) listeners bind IPv4 loopback. [Admission](../native/service/src/incoming.rs) checks the peer too. The [dual guest relay](../test/guest/quorum-growth/vm/dual/tools/relay.rs) puts the client and backend paths through one control guest. |
| Router to owner and voter | The [bootstrap](../native/service/src/frontend/cluster/catalog/config.rs) stores ports and identities. [Owner calls](../native/service/src/frontend/owner.rs) and [etcd calls](../native/service/src/frontend/cluster/catalog/client.rs) normally dial loopback. The [guest resolver](../native/service/src/guest.rs) fixes one adjacent peer per owner and a separate three-voter network. |
| Strict recovery | Standard standalone routers support three acknowledgements. Verify the [pool startup policy](../native/service/src/frontend/cluster/catalog/pool.rs) against the enrolled policy before using a local pool. The [installed team kit](../deploy/team/forge-team-cache), shared large profile and [permanent replacement](../native/service/src/frontend/cluster/catalog/growth/recovery.rs) require two. A two-ack receipt with durable repair debt cannot satisfy the [first replicated contract](PRODUCTION.md#data-contract). The enrolled policy is immutable. |

The standard [reclaim](../native/service/src/frontend/cluster/catalog/reclaim.rs)
and [sweep](../native/service/src/frontend/cluster/catalog/turnover.rs) commands
check surviving owners against pins from the selected catalog epoch.
The preflight exercises the guest resolver. Inspect the shared
serving and maintenance address selection from the repository root.

```sh
frontend=native/service/src/frontend
catalog="$frontend/cluster/catalog"
rg -nF 'source.survivors().await?' "$catalog/reclaim.rs" "$catalog/turnover.rs"
rg -nF 'health::owner_endpoint(port)?' "$catalog/reclaim.rs"
rg -nF 'owner_address::resolve(port)?' "$frontend/owner.rs" "$frontend/cluster/health.rs"
bash test/guest/test-owner-address.sh
```

Ordinary serving and maintenance commands still select loopback. The
explicit guest profile selects fixed links and exposes no maintenance
commands. Keep remote reclaim and sweep disabled until both use authenticated
routes bound to the selected catalog epoch.

Keep listeners local. Before a remote trial, bind authenticated routes to
the enrolled identities and deployment failure domains, including probes
and maintenance. Test peer rejection, permission boundaries and stale
routes. Provide independent client failover and fenced replacement that
preserves three acknowledgements. Reopening the original pinned disk
covers a different failure from replacing it with an empty disk.

### Evidence on owner-supplied hosts

Check the declared host, power or rack boundaries and durable volume
identities independently. Enroll against all three matching voters.
Preserve the bootstrap, owner pins and voter data. Keep an independent log
of attempts and acknowledgements outside the failure under test.

* Require three payload commits on distinct hosts before quorum publication.
  On one host loss, check existing hits and deferred downloads through the
  same client address with cold RAM. Refuse fresh writes to the affected
  triple with a retryable error. With no voter majority, refuse publication.
  Resolve ambiguous replies by readback. Bytes on two owners alone cannot
  establish publication.
* Adapt the [read-only and direct owner probes](../native/service/examples/quorum-probe/README.md)
  and [catalog audit](../native/service/examples/quorum-audit/README.md) to the
  authenticated paths. Verify each copy before repair and after cold reopen.
  Repeat during append with a second triple, require unaffected progress,
  interrupt replacement, restore from backup and reconcile every receipt.
* Set budgets first. Preserve failed RPCs, retries, fallbacks, refused
  writes and failed builds. Measure foreground p99, queues, RAM, space,
  physical device and network counters, time to restore redundancy and
  [cost per successful build](CACHE_COST.md) under equal durability.
  The [release gates](PRODUCTION.md#evidence-required-before-release) stay open.

## Shared metadata

For the opt-in owner check, [run the five paired trials](VERIFY_LOAD.md#shared-catalog)
and inspect both summaries. Exercise the real voter tests there as well.
They keep an owner offline during action checks and replace a pool worker.
The serial trial measures loopback traffic. It leaves the impact of
concurrent reads, repair and CPU saturation open.

Run the [owner identity and placement checks](QUORUM_HEALTH.md) and the
[two endpoint drills](../native/service/examples/quorum-drill/ENDPOINT.md).
Check both the process result and the evidence for the interrupted and
reissued read. The controller must reject an unexpected response,
connection count or unverified prefix. These drills run on loopback.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test catalog_presence --test quorum_contract \
  --example quorum-drill --example quorum-probe
```

For a focused Linux check run the prepared-destination fixtures together.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test catalog_presence rollback_fixture:: -- --test-threads=5
```

A scripted destination keeps its original listening socket while the
real owner stops. Enroll through that socket, check the enrolled pin and
hold the health reply across an abort. The command must fail with an
empty report when the revision changes. Also require the raw reset and
mixed refusal cases to reach the pinned request on the same socket. A
failed attempt to bind an enrolled port is a fixture failure and gives
no evidence about rollback.

Use the [catalog checks and recovery commands](QUORUM.md#reproduce) for
the fixed three-voter profile. CI runs the in-process transaction fixtures,
real router and owner tests, guest configuration refusals, evidence readers
and offline process scripts. The process drill additionally needs local
etcd and etcdctl binaries. The [guest trial](../test/guest/quorum/GUEST.md)
requires a separate disposable environment and preserved volumes. Keep
the operator, process and guest results separate.

The [pooled ten-guest drill](../test/guest/quorum-growth/vm/POOL.md) adds an
automatic router-worker replacement during the owner and voter outage.
The offline `pooled-outage` verifier checks the two boot phases, ten
ordered disk attachments and original role witnesses. The
[interrupted transfer](../test/guest/quorum-growth/vm/POOL.md#sample-continuity-during-worker-loss)
adds a deliberate partial ByteStream read and a separate duplicate write.
Verify that the read retry overlaps the write before its acknowledgement.
The check includes connection setup. It cannot establish overlap inside
the server.

The [dual-router drill](../test/guest/quorum-growth/vm/dual/README.md)
forces one of two router guests off after a prefix of a read. Require
the same client address, one failed call and one successful full retry
through the surviving router. A new write must reach both triples while
placement is still pending. On the next outage, stop one owner and one
voter, check all six repair entries, then require zero after repair.
Reopen the twelve disks and audit all 30 copies directly. The verifier
binds each role to its own boot transcript and executable digests.
Run its offline fixtures as well as the two guest phases. A clean
transcript replay alone cannot qualify a new service binary.

[Quorum capacity](QUORUM_CAPACITY.md#verification) checks exact headroom
with three real loopback owners and three synthetic catalog voters. Stop
one owner and require exit 1 with the unchanged catalog accounting,
unknown group headroom, and usable samples for both survivors. The real
voter deployment remains a separate acceptance run.

The [quorum inventory checks](QUORUM_INVENTORY.md#verification) exercise
historical receipt paging, sealed action summaries and cursor refusal
after compaction or a changed placement. Qualification of reclamation
also requires independent physical replica checks.

For [online catalog expansion](QUORUM_GROWTH.md), follow the
[loopback and ten-guest procedures](../test/guest/quorum-growth/README.md).
Verify a destination miss after a complete foreground acknowledgement,
three matching copies before activation, rejection of stale worker claims,
and exact route, action and replica agreement after a second boot. Also
exercise cancellation when a prepared destination goes offline. Keep
strict catalog results separate from the local two-copy profile.

For [owner-local destination checks](QUORUM.md#verify-on-the-destination-owners),
run these focused commands on Linux from the repository root.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --features guest-lab --test quorum_cli_lab local_verification_opt_in_is_reserved_for_quorum_copy_workers -- --exact
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service frontend::cluster::catalog::routing::tests::prepared_route_inherits_worker_verification_in_both_views -- --exact
```

The CLI fixture checks the normal and guest operator forms. The routing
fixture checks that both prepared views inherit the worker choice while
keeping all three acknowledgements in either bootstrap policy. Use the
[four fresh guest plans](../test/guest/quorum-growth/vm/TRAFFIC.md) for a
transfer comparison. Keep seeding, caller restage and the final replica
audit outside the measurement window. Save the raw NIC samples and
CONFIG receipts. The trial covers one physical host and does not measure
CPU cost or physical storage I/O. Follow the [capture layout](../test/guest/quorum-growth/vm/TRAFFIC.md#replay-a-complete-measurement)
and replay each quartet from its own root.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml --example quorum-guests
cargo run --locked --offline --release --manifest-path native/service/Cargo.toml \
  --example quorum-guests -- traffic "$TRAFFIC_ROOT"
```

For the [opt-in shared two-copy policy](decisions/0020-catalog-repair.md)
use both the [process exercise](QUORUM_DRILL.md#combined-owner-and-voter-outage-after-an-append)
and the [ten-guest recovery procedure](../test/guest/quorum-growth/vm/OUTAGE.md).
Retain both sets of serial logs. On a Linux build host run these checks
from the repository root. Set `OUTAGE_ROOT` to the parent of the two
phase directories `fresh` and `reopen`.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service --test quorum_contract --test catalog_presence --example quorum-guests
sh test/guest/quorum-growth/test-outage-evidence.sh
sh test/guest/quorum-growth/vm/outage-test.sh
cargo run --locked --offline --manifest-path native/service/Cargo.toml \
  --example quorum-guests -- outage "$OUTAGE_ROOT"
```

Require matching cold volume receipts on all nine owner and voter disks.
The first paired run predated these receipts. A replay of those earlier
logs must fail. The repeat verifies all 20 boots, the eight paired writes,
six outstanding tickets on both sides of the router restart, a zero queue
with the third voter still offline and identical catalog and replica
identities after a full restart. The host checker assumes a trusted log
collector. Preserve the source revision and disk map with the logs.

### Interrupted expansion on a shared catalog

On Linux run the transaction, transport and probe fixtures from the root.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --features guest-lab --bin forge-service --test catalog_presence \
  --example quorum-growth-probe
```

Require the batch and ByteStream callers to finish the triggering upload
on the original route after a pending owner disconnects. Verify both
one-time rollback and the cases where activation or a newer prepare
wins. A quota refusal, a generic unavailable response or a mismatched
pin must leave the prepare intact. Check that a missing original copy
requires an atomic receipt and repair ticket. The
[single-guest loopback drill](QUORUM_DRILL.md#pending-destination-loss-and-retry)
runs each protocol first, reopens the original stores before retrying the
append, and independently verifies replica bytes and catalog visibility.

For the [ten-guest pending-loss drill](../test/guest/quorum-growth/vm/OUTAGE.md#pending-destination-loss-during-prepare),
use a separate set of persistent volumes for each protocol order. Keep
the destination owner and voter down through both router restarts and
the original placement audit. After the owner returns, retry the append
with the third voter still down. Then restore the voter, shut down
cleanly and cold-boot the same volumes. All ten guests share one
physical host.

On a Linux build host set `PENDING_ROOT` to one capture's parent of
`fresh/` and `reopen/`. Run from the repository root for each order.

```sh
CARGO_BUILD_JOBS=1 cargo run --release --locked --offline \
  --manifest-path native/service/Cargo.toml --example quorum-guests -- pending "$PENDING_ROOT"
```

Require schema `forge-quorum-pending-guests-v2`, 20 distinct boots, nine
matching owner and voter volume receipts, and the expected first
protocol. Require one abort and zero outstanding repair tickets at cold
reopen, and match the CONFIG bytes, revision and ordered owner pins
across boots. Check seven objects, 21 destination copies, 14 routed
reads, 14 completed write-status checks and two seed action reads in
each cold audit. Require 10 launcher-bound slots, 10 matching image
identities and four matched outage witnesses. Retain both phases' serial
logs and the trusted launcher's original stdout. `pending-legacy`
replays historical v1 captures with guest receipt checks only.
The [recorded v2 trials](../test/guest/quorum-growth/vm/OUTAGE.md#recorded-v2-trials)
passed both protocol orders and matched 40 distinct boot IDs across runs.

### Quorum router metrics and repair retries

Run these focused Linux tests from the repository root with locked
dependencies cached. They use synthetic loopback peers and the real
router process.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test catalog_presence metrics::quorum_metrics_show_only_the_committed_group_prefix_without_catalog_rpc -- --exact
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test catalog_presence repair_meter::
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service frontend::cluster::catalog::operations::tests::repair::
```

The metrics fixture requires independent router listeners, excludes
prepared and aborted groups, and reveals each new group only after the
corresponding router installs the commit. It checks zero group counters before
traffic and makes repeated scrapes with the catalog unavailable while
asserting no new catalog calls. The retirement tests require exact
revision matching and no completion credit after a lost response.
The [retry fixture results](QUORUM_DRILL.md#retry-ordering-and-metrics-fixtures)
record the bounded source-read cases.

Run the [isolated guest protocol](GUEST_DISKS.md) for persistent disk, unavailable owner and independent replica checks. On Linux from the repository root, run the guest-lab CI command:

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml --features guest-lab \
  --bin forge-service --test guest_cli --example guest-load --example guest-k3s \
  --example disk-reopen --example disk-deltas --example disk-receipts --example pressure-reopen \
  --example guest-usage --example guest-summary --example guest-cost \
  --example guest-cost-replay --example guest-expansion-cost --example pod-traffic
```

The `guest-k3s` tests consume synthetic evidence offline. Run the
[K3s lifecycle lab](K3S_REOPEN.md) separately in disposable guests and
replay the private control console with `guest-k3s verdict chart` or
`guest-k3s verdict distributed`. The [recorded candidate runs](K3S_REOPEN.md#recorded-candidate-runs)
include both inline chart binding witnesses and the direct read on the
returning owner. Use `distributed-routed` only for older routed-only logs.

The [traffic drill](../test/k3s/traffic/README.md) has separate receipts.
Check the offline fixtures in CI and run the [four-guest scenario](K3S_REOPEN.md#foreground-traffic-and-repair)
in fresh guests. Preserve all foreground attempts and direct read results.

    cargo test --locked --offline --manifest-path native/service/Cargo.toml --example guest-load -- verify_owner_is_unavailable_without_guest_lab
    cargo build --locked --offline --manifest-path native/service/Cargo.toml --example guest-k3s
    PATH="$PWD/native/service/target/debug/examples:$PATH" sh test/k3s/traffic/test-ledger.sh
    sh test/k3s/traffic/test-status.sh
    sh test/k3s/traffic/test-direct.sh

With Helm on PATH, run the offline mount and cleanup faults using
`cargo run --locked --offline --manifest-path native/service/Cargo.toml --example guest-k3s-audit`.
The fixture uses a local stand-in for kubectl. It renders the actual audit template
and checks the container, writable root mount, claim identity and deletion rules.
The five offline Helm calls share 25 seconds of elapsed command time. The first
can use up to 10 seconds for startup and rendering. Each later call gets at most
5 seconds or the remaining budget, whichever is smaller. The shell guards keep
their own deadlines. Run the budget and failure checks on Unix without Helm
using `cargo test --locked --offline --manifest-path native/service/Cargo.toml --example guest-k3s-audit`.

The [guest scale cost verifier](GUEST_SCALE.md#phase-cost-verifier) has
a CLI replay using deterministic snapshots. Run it on Linux from the
repository root. It exercises synthetic seed and hit phases and compares
one 3/6/12-owner triplet. It retains both HWM samples when growth is
unavailable due to a regression. The negative fixtures cover decreasing
block and CPU counters, changed process identity or boot, incorrect HWM
growth, impossible RPC timing, and substituted trial, range or owner
evidence.

```sh
cargo build --offline --locked --manifest-path native/service/Cargo.toml \
  --example disk-deltas --example guest-usage --example guest-cost \
  --example guest-summary --example guest-cost-replay
examples=native/service/target/debug/examples
"$examples/guest-cost-replay" "$examples/disk-deltas" "$examples/guest-usage" \
  "$examples/guest-cost" "$examples/guest-summary"
```

The `guest-load` example tests also cover the
[routed read diagnostic](../native/service/examples/guest-load/ROUTING.md)
with deterministic scheduling, reply validation and accounting fixtures.
Keep that workload separate from the fixed guest scale series.

On Linux run `cargo test --offline --locked --manifest-path native/service/Cargo.toml --lib --test retained_replay --test retention --test retention_batch --test replica_admission --example refusal-cost --example retention-cost`. Compare [successful replacement](REFILL_COST.md) against [rejected replacement](REFUSAL_COST.md) and retain the [mixed workload](RETENTION_COST.md) as a separate latency check.

Run `cargo test --offline --locked --manifest-path native/service/Cargo.toml --lib --bin forge-service --example growth-load --example growth-index-cost --test growth_outage --test growth_dependencies --test prefill_policy` on Linux. Check [stopped growth](GROWTH_INDEX_COST.md) and [live resumption](GROWTH_RESUME.md) with separate measurements.

Run `cargo test --offline --locked --manifest-path native/service/Cargo.toml --test batch_fairness --test mixed_foreground --example readwidth-load` on Linux. Compare [owner restart traffic](READWIDTH_RESTART.md) under the same read fanout and record failed trials.

Run `cargo test --offline --locked --manifest-path native/service/Cargo.toml --test repair_verification --example repair-cost --example pressure-summary --example rejoin-load` on Linux. Compare [isolated repair](REPAIR_COST.md) and [paced writes](REJOIN_PRESSURE.md#verification-mode-under-load) separately. Check [paired trial summaries](PRESSURE_SUMMARY.md) against the original logs.

On Linux run `CARGO_BUILD_JOBS=1 cargo test --offline --locked --manifest-path native/service/Cargo.toml --test repair_stall --test repair_stall_bounds --example stall-cost`. Require a healthy group's repair to commit during a held peer response. Check that two repair reads overlap only across groups, a third repair stays queued, and held foreground uploads use the remaining slots. Hold both uploads before admitting a primary repair to check that assistance leaves the last slot free. Keep queued rows through destination readback and verify exact bytes and an empty reopened ledger. Use the [paired benchmark](STALL_COST.md) to measure observed completion and cost separately from those correctness checks.

On Linux run `cargo test --offline --locked --manifest-path native/service/Cargo.toml --test recovery_transfers --example rejoin-load --bin forge-service` and the [foreground repair workload](REJOIN_PRESSURE.md). Verify progress while two uploads hold slots, deferral with three held, and every copy after completion.

On Linux run `cargo test --offline --locked --manifest-path native/service/Cargo.toml --bin forge-service --test recovery_progress --example rejoin-load` before the [repair isolation comparison](REJOIN_ISOLATION.md). Confirm the exact remaining digests and lengths across router restarts.

Use the [scrub checks](SCRUB.md#verification) to verify the exact busy-owner
retry, unchanged peer cursors and single-attempt reconciliation. Keep the
quota-limited repair worker live while checking the partial inventory.

Run `cargo test --locked --offline --manifest-path native/service/Cargo.toml --lib --test rejoin_concurrent --test edge_debt_batch --test edge_debt_live --test outage_scrub --example rejoin-load -- --show-output` on Linux. Check the completion test output for index write bytes and sync calls. Follow the [restart load procedure](REJOIN_LOAD.md) to measure acknowledgement rates and inspect all assigned copies.

On Linux run `cargo test --offline --locked --manifest-path native/service/Cargo.toml --test edge_debt_batch --test edge_debt_live --test edge_lifecycle --bin forge-service`. Verify exact repair entries after authority restart, separate groups, duplicate batch items, degraded upload status and repair completion. Exercise the [rollout order](EDGE.md#degraded-writes-during-owner-restarts) before enabling the local option.

Run `cargo test --locked --offline --manifest-path native/service/Cargo.toml --test verify_protocol --test verify_live --example verify-load --bin forge-service` on Linux. Exercise mixed versions, warmed corruption, restart, malformed receipts and durable repair. Follow [the paired load protocol](VERIFY_LOAD.md) to measure whole-cluster costs.

Run `cargo test --offline --locked --manifest-path native/service/Cargo.toml --test range_framing --test closure_stream --bin forge-service --example router-memory` on Linux before measuring [router high water](ROUTER_MEMORY.md).

On Linux run `cargo test --locked --offline --manifest-path native/Cargo.toml --no-default-features --lib --test stream_verification` and `cargo test --locked --offline --manifest-path native/service/Cargo.toml --test cold_proof --test growth_dependencies --test range_pressure --example cold-rss --example repeat-extent`. Compare [cold range memory](COLD_RSS.md) and [full repeated reads](REPEAT_EXTENT.md) separately.

Run `cargo test --offline --locked --manifest-path native/service/Cargo.toml --test edge_lifecycle --test edge_outage --test edge_pinning --example edge-load` on Linux. Verify the [startup and growth sequence](EDGE.md), then run [fixed-client comparisons](EDGE_LOAD.md) with equal client counts.

Run `cargo test --locked --offline --manifest-path native/service/Cargo.toml --test replica_admission` on Linux. Compare all three reopened stores with ordinary admissions, including partial capacity failure and retry. Measure [replica writes](REPLICA_LOAD.md) separately from end-to-end growth.

Run `cargo test --locked --offline --manifest-path native/service/Cargo.toml --test growth_dependencies --example growth-actions --bin forge-service` on Linux before the [paired cutover benchmark](GROWTH_ACTIONS.md). Exercise `--wide` to cross 4,096 dependencies and `--full` for larger payloads. Confirm all three destinations, action bytes and report totals.

## Parallel mirrors

Follow the [batch read load protocol](READWIDTH_LOAD.md) for paired one-, two- and four-group runs. Report unsuccessful calls separately from verified latency.

Run `cargo test --offline --locked --manifest-path native/service/Cargo.toml --test readwidth --test group_parallel --test wave_overlap --bin forge-service` on Linux. Confirm that the opt-in read scheduler can reach two groups before either replies and that successful items never enter subsequent replica queries.

On Linux run `cargo test --offline --locked --manifest-path native/service/Cargo.toml --test group_parallel --example group-load --bin forge-service` for group barriers, contention, slot lifetime and placement-order failures. Follow [the mixed presence comparison](GROUP_LOAD.md) to check refusals alongside successful latency.

On Linux run `cargo test --locked --offline --manifest-path native/service/Cargo.toml --bin forge-service --test wave_overlap --test wave_failure --test wave_pressure --test wave_integrity --test wave_missing --example wave-load`. Use the [paired release workload](WAVE_LOAD.md) for throughput and [replica bounds](REPLICA_BOUNDS.md) for remaining stress cases.

## Directory results

Run the [Tree client replay and old-binary test](DIRECTORY_OUTPUTS.md)
on Linux. Use fresh output bases. Require two local actions in the control,
cold and edited phases and two remote hits for warm and strict reopen.
After the final stop, compare both directory versions and all file bytes
directly on all three assigned mirrors. For `--tree-shards`, require
off-group absence as well. The six-owner guest replay checked 15 positive
and 15 negative placements on both sides of the restart. Run the synthetic
cross-shard and catalog cases as well. They exercise missing, damaged and separately advertised
directories, bounded graph expansion, repair after a two-copy acknowledgement,
retention, growth and refusal of an incompatible volume.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --lib --bin forge-service --test action_directories --test catalog_presence \
  --test reopen_action_eviction --test growth_dependencies --test closure_stream \
  --test verify_live --test retention --example bazel-evidence
```

## Bazel smoke

Build the test-only HTTP cache and deterministic payload generator on
Linux or Windows from the repository root.

    cargo test --locked --manifest-path native/Cargo.toml --no-default-features --example bazel-http
    cargo build --locked --manifest-path native/Cargo.toml --no-default-features --example bazel-http

On Linux with Bazel 7.6.1 on PATH, run one smoke per transport.

    bash scripts/linux-smoke.sh --http
    bash scripts/linux-smoke.sh native/service/target/release/forge-service

The second command uses the built Linux service and may take an optional
`--frontend` argument. The shell helper uses the debug HTTP example by
default. Set `FORGE_BAZEL_HTTP` to an absolute executable path to use a
different build. The example generates the same 5 MiB input for each
transport as the historical shell fixture. New output bases check
cold and edited misses, a warm remote hit, and exact output bytes.

On Windows with PowerShell 7 and Bazel 7.6.1, run the existing PowerShell
smoke through the fixture. Substitute the local executable for `BAZEL`.

    cargo run --locked --manifest-path native/Cargo.toml --no-default-features --example bazel-http -- --bazel BAZEL

The harness also requires an HTTP action upload and a successful GET
whose referenced CAS files and logs are present. This test cache keeps
data in memory for one run. It binds an ephemeral loopback port, serves
one request at a time, caps retained bytes and entry counts, and uses
absolute request deadlines. Persistent HTTP serving is outside its scope.

The early rejection regression sends 16 KiB with duplicate lengths before
reading the response. It requires a complete 400 reply, EOF and no cache
entry. On macOS, closing the connection with unread input reset the
client in 20 of 20 reproductions. The fixture now closes its write half
after replying and discards at most 64 KiB of in-flight input within
250 ms and the original request deadline. Both the original rejection
case and this regression passed 500 consecutive local runs each. A
larger or slower sender can still see a reset when the drain ends.

The Linux launcher gives each build 120 seconds by default. Set
`FORGE_SMOKE_BUILD_SECONDS` to an integer from 1 to 120 for a shorter
budget. The launcher sends TERM and then KILL to its owned process groups
and limits its reaping wait. Run `bash scripts/test-linux-smoke.sh` for
normal exit with a lingering descendant and for TERM-resistant build,
frontend and owner processes. The check uses synthetic commands and
temporary directories.

On Windows the Rust launcher gives the PowerShell script five minutes.
The script enrolls its dedicated process in a kill-on-close Job Object
before starting Bazel. If Windows refuses the assignment, the smoke
stops before starting a build. Termination covers processes in that job.
A forced launcher exit can leave its disposable scratch directory.

## Node reference baseline

On Windows with Node 24.24.0 the seeded replay inserted an 8 MiB blob and a version prefixed with one byte. The second version added 141,529 bytes. The two manifests referenced 100 distinct chunks totaling 8,530,137 bytes for 16,777,217 logical bytes. A repeated upload left the revision at two. Database and WAL file contents matched before and after the read loop.

This synthetic case exercises boundary recovery. It cannot establish NVMe endurance, representative build deduplication or competitive superiority. The [historical benchmark guide](BOUNDED.md) identifies the source revision for reproduction.

Historical. The retired SQLite server and its original Bash and Node
commands are available in the [reference checkout](BOUNDED.md). Its
replay compared SQLite database and WAL contents around verified reads.
Those checks could not detect identical rewrites. Keep that result
separate from current Rust service evidence.

## M1 verification workloads

Provide a single documented local command and a short CI mode. Generate fixtures from a fixed seed without network access. Include a versioned, small machine-readable result and a concise report. Keep large traces, databases and machine identifiers out of Git.

1. **Known answer.** Compare CDC and whole-object modes on the same 8 MiB payload, one-byte prefix edit, repeated content and unrelated pseudorandom objects. Verify every returned byte. Include tiny independent objects to expose chunk and index overhead.
2. **Pressure.** Warm to at least 90% of the payload cap. Ingest at least five times that cap while repeatedly requesting a fixed hot set. Replay identical ordered operations per policy. Track misses and actual rebuilds. Measure read-only and mixed phases separately.
3. **Independent accounting.** Derive live unique bytes from distinct reachable chunk IDs, including repeat references and AC replacements. Compare with the database and API at the same revision. Check failed writes, crash or rollback, reopening and stale action behavior.
4. **Real build.** Verify original cold, clean warm and edited builds over both protocols. Check cache evidence and bytes. Include compiler-produced artifacts when tools are available. Record toolchain versions.

## Reporting rules

Record Git SHA, dirty state, workload version, commands, seed, OS, CPU, RAM, filesystem, runtime, cache budget, concurrency, journal settings and warmup. Label shared cloud runners. Alternate comparison order, run at least five measured trials per variant outside CI, and publish all trials, median and range. For latency record the sample count, p50, p95 and p99. Flag insufficient samples. Do not compare independent machines as if paired.

| Measure | Definition |
| --- | --- |
| Deduplication savings | 1 minus unique live payload divided by live logical bytes at the same snapshot |
| Hit rate | Verified successful cache lookups divided by eligible lookups, split by CAS and AC |
| Refresh bytes | Payload bytes rewritten to retain an entry because it was read |
| Application write ratio | Measured application writes divided by new encoded payload admitted in the interval. Report raw bytes when denominator is zero. |
| Host writes | Isolated device counter delta with named counter and units. Report unavailable on shared hardware without attribution. |

Report insert, metadata, journal and maintenance writes separately where observable. Never sum overlapping layers. Explain how measurements are collected and what they omit. A noisy timing regression triggers investigation. Integrity violations, dangling references, quota violations and read refresh writes fail the run.

## Benchmark v2

Historical. In the [reference checkout](BOUNDED.md), run `node tools/benchmark.mjs > /tmp/forge.json` on Linux. Add `--ci` for one pair. Compare phases with matching `requestHash`, the SHA-256 of concatenated compact JSON arrays for fixed requests. Each put includes the operation, kind, key and content digest. Each get includes the operation, kind and key. The mixed phase pins 384 requests independently of any cache misses. The separate `operationHash` includes repair puts and get outcomes. Phase time includes both hashes, validation and repairs. Avoid pooling v1 and v2 timings.

Each phase records process CPU microseconds, endpoint RSS in bytes and Linux [process I/O](https://man7.org/linux/man-pages/man5/proc_pid_io.5.html) around replay. These include harness work and sampling overhead. RSS endpoints can miss peaks. The `close` map measures each store close separately, including any final checkpoint. Setup, audits and cleanup fall outside both intervals.

- `wchar` counts bytes accepted by write-like calls and `syscw` counts calls. Both include unrelated process traffic.
- `write_bytes` tracks bytes charged for writes to storage and `cancelled_write_bytes` tracks cancelled writeback separately. Neither measures NVMe host writes. Missing, unsafe or regressing counters yield null.
- Linux `allocatedBytes` sums 512-byte blocks reported for the database, WAL and shared memory after the phase. Other platforms report null. This snapshot can miss temporary peaks and shared filesystem extents.

## HTTP pair v1

Historical. In the [reference checkout](BOUNDED.md) on Linux with Node 24, Python 3, Rust 1.89+, a C compiler and procfs, install dependencies with `npm ci --ignore-scripts`. Run `python3 scripts/http_pair.py > /tmp/forge-http.json`. Set TMPDIR to select the filesystem. The runner builds the locked release, alternates five pairs of fresh stores and checks every response. It binds both implementations to loopback on ephemeral ports.

Each 64 MiB store gets 16 warmup PUT/GET pairs, then 128 distinct 60 KiB PUTs each followed by an immediate GET. This tests low occupancy and warm reads. The client includes TCP connection setup in latency. GET validation falls outside request latency but inside elapsed time. Server CPU covers the measured loop. Peak process RSS includes startup. Node also starts an idle gRPC listener. Both use SQLite WAL/FULL. Rust separately syncs segments and limits physical segment length. Node limits live unique payload. Do not extrapolate to eviction, concurrent load or equal device writes.

## Large-object authorities

Use the [large-cluster setup and recovery guide](LARGE_CLUSTER.md) for the
strict loopback profile. Run these focused Linux checks from the repository
root with the locked dependencies cached.

```sh
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test large_router_policy --test large_cluster --test large_cluster_action
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service spool
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service frontend::cluster::stream::replay_
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service scratch_cancel_skips_queued_replay_before_its_deadline
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --lib store::large_read::tests::interrupts_verification_within_repeated_extents -- --exact
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service bytestream::large::tests::cancelled_verification_waiting_on_store_lock_skips_payload_scan -- --exact
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test large_router_interruption interrupted_final_large_replica_cannot_ack_and_retry_restores_all_copies -- --exact
```

Require startup refusal for incompatible roles, profiles, scratch leases and
owner identities. Check exact 16 MiB plus 37 byte readback through the router
and on all three owners after strict restart. Exercise scratch exhaustion
before owner I/O, cancellation and response framing, and reject action
publication when a required large replica fails verification.

The scan regression cancels during hashing after manifest validation and
requires `Interrupted` without a reader. With cancellation disabled, its
range read must still detect damage outside the range. The worker
regression cancels after the worker enters but before it takes the store
lock. It requires the worker to skip payload verification after the lock
is released and return both permits. The interrupted-write fixture also
checks scratch reuse, a strict missing status, and exact copies after
retrying the original upload from offset zero.

With router RAM enabled, the large-cluster fixture warms a small object,
then verifies exact bytes above the 4 MiB RAM ceiling and above the
16 MiB buffered limit. Both sizes must reach the assigned nonzero group
without publishing a RAM entry. The full and ranged scratch replays
must also leave RAM lookup counters unchanged.

The large-cluster outage test holds a real owner's response after a
partial transfer. It kills and reaps that owner before cutting the
reply, then checks that the same request completes from a verified
survivor. With all owners down, the large read must fail before
exposing a stream while the small RAM hit still succeeds. Reopening
the original owner store must restore verified large reads.

For the two ignored exact-limit cases, use a private `TMPDIR` on an
isolated ext4 test volume with space for three copies, indexes and scratch.
Run one at a time using the [serial ceiling procedure](LARGE_CLUSTER.md#run-the-serial-ceiling-tests).

```sh
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test large_cluster large_cluster_accepts_exactly_128_mib -- --ignored --exact --test-threads=1
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test large_cluster outage::exact_128_mib_read_recovers_from_owner_loss -- --ignored --exact --test-threads=1
```

These checks cover a single physical failure domain. Follow the
[production requirements](PRODUCTION.md) for independent hosts, disk
failure, and sustained resource qualification.

### Large-cluster live append

Use a private `TMPDIR` on a disposable Linux filesystem that supports
`O_TMPFILE`, with room for six or nine owner stores and their staging files
plus the authority spool. Run the ignored drills individually from the
repository root. See the [setup and capacity guide](LARGE_CLUSTER.md#capacity-and-failure-behavior).

```sh
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test large_cluster growth::large_live_append_moves_exact_objects_and_reopens \
  -- --ignored --exact --test-threads=1
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test large_cluster overlap::large_append_bridges_late_key_while_copy_is_held \
  -- --ignored --exact --test-threads=1
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test large_cluster two_to_three::large_live_two_to_three_requires_committed_cli_order \
  -- --ignored --exact --test-threads=1
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test large_cluster tree_move::nested_large_tree_leaf_uses_new_placement_after_live_growth_and_reopen \
  -- --ignored --exact --test-threads=1
```

- The one-to-two drill checks moved and stationary objects, action
  dependencies, strict write refusal with one target owner offline, and
  exact copies after strict reopen and retry.
- The overlap drill holds a migration write while the original connection
  serves a stationary read and dispatches a sealed moving write that
  sorts behind the scan. It checks the exact acknowledgement and requires
  `moved=1`. After stopping the original owners, it checks both moving
  objects through the same connection and directly on all three destinations.
- The two-to-three drill preserves the original base manifest, refuses a
  reordered explicit startup list, and checks the published receipt,
  exact bytes and action dependencies after strict reopen in committed order.
- The Tree drill keeps the descriptor on the original owners and moves
  a large nested file. It checks the missing-file refusal, exact restored
  action and separate placement of descriptor and leaf after strict reopen.

The drills exercise a single action authority on loopback. Capacity and
latency under sustained load require separate measurement.

### Large two-ack recovery and live append

Follow the [large two-ack operator procedure](LARGE_REPAIR.md#append-a-triple-while-serving).
Use the explicit Linux loopback authority with an existing private scratch
directory and pinned large owners. Run from the repository root with locked
dependencies cached. Place `TMPDIR` on a disposable filesystem that supports
`O_TMPFILE` and read-only reopening through `/proc/self/fd`. Leave space
for six owner volumes, the action index, retained source copies and scratch.

```sh
CARGO_BUILD_JOBS=1 cargo test --locked --offline --release --manifest-path native/service/Cargo.toml \
  --test large_router_policy --test large_two_ack --test large_ack_fences \
  --test large_rejoin --test large_healthy_append --test large_ledger_reopen -- --test-threads=1
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service frontend::cluster::live::growth_fence_tests::
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service frontend::cluster::stream::buffered_budget_tests::
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --lib store::repair_presence::
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service frontend::cluster::cas::large_unary_tests::
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service frontend::cluster::actions::large_two_ack_tests::
CARGO_BUILD_JOBS=1 cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service frontend::cluster::repair::large::tests::
```

- Require exact durable debt across an authority restart with an owner
  absent. Restore the original owner and verify all copies directly after
  strict reopen. Require three-ack startup to refuse while debt exists and
  to succeed after a drain and audit.
- Fill the ledger to 65,536 entries with one acknowledged object and
  synthetic rows. Retrying that object must preserve its obligation.
  A new degraded write must fail at capacity even if both reachable
  owners stored the bytes. A restart cannot turn that refusal into
  completed status while the third owner is absent.
- End a grow request while the authority is waiting for the ledger lock.
  Require the original route to stay installed throughout. Repeat with
  an empty ledger and an unavailable original inventory. Even a brief
  switch to the three-ack bridge fails these checks. An expired buffered
  upload must never reach a peer or start a repair.
- Reject a wrong pin, an owner quota refusal or loss of a second owner
  without creating new debt for the failed write. Preserve existing debt
  when repair or rollback is refused. Exercise a small batch and buffered
  ByteStream repair after a wrong member briefly occupies the original port.
- Require a weighted live append to refuse outstanding debt without
  publication. Drain with the original owners, then append on the same
  running authority and verify the moved object on each new owner.
  Strictly reopen with the complete triples in committed order. Take one
  new-group owner offline, acknowledge a fresh large write, verify its
  exact generation-2 repair obligation across restart and independently
  read all three copies after repair.
- Verify complete owner responses before counting presence or repair
  evidence. An owner-originated `UNAVAILABLE` cannot substitute for a
  locally observed socket failure. An action update requires all three
  verified dependency copies, including nested Tree files. A repair
  requires a clean post-upload readback before it can retire its ticket.

Run the two ignored two-ack drills separately. Use six dedicated owner
stores for the loss drill. For the ceiling drill, provision at least
1 GiB available on the private test filesystem. That run retains a
128 MiB object and a second object above 16 MiB across three owners
alongside scratch and indexes.

```sh
CARGO_BUILD_JOBS=1 cargo test --locked --offline --release --manifest-path native/service/Cargo.toml \
  --test large_growth_loss large_two_ack_aborted_append_keeps_old_debt_and_retries_on_the_same_authority \
  -- --ignored --exact --test-threads=1
CARGO_BUILD_JOBS=1 cargo test --locked --offline --release --manifest-path native/service/Cargo.toml \
  --test large_two_ack maximum_large_acknowledgement_survives_and_repairs \
  -- --ignored --exact --test-threads=1
```

The loss drill holds a copy to the last destination while a stationary
write succeeds on the current placement. It then removes the destination
and requires an abort, preserves the stationary acknowledgement, admits
degraded debt on the old route, and retries online after repair. After
publication it tests new-group repair and stale generation refusal.
The ceiling drill exercises outage and restart at the maximum object size
with a fixed placement. These are bounded process drills on one physical
host. Collect p99, refusals, scratch occupancy and device traffic in
separate trials. [Large repair measurement protocol](LARGE_REPAIR_COST.md)

### Owner-local checks for large repair

Run the [two wire-cost arms](../native/service/examples/verify-load/SHARED_REPAIR.md)
in separate isolated guests. For the process checks below, export
`FORGE_TEST_ETCD` and `FORGE_TEST_ETCDCTL` as absolute paths to the pinned
Linux binaries. Allow at least 768 MiB of disposable test scratch and
separate build space.

```sh
cargo test --offline --locked -j 1 --manifest-path native/service/Cargo.toml \
  --bin forge-service repair::large:: -- --test-threads=1
cargo test --offline --locked -j 1 --manifest-path native/service/Cargo.toml \
  --bin forge-service verify_completion_tests:: -- --test-threads=1
cargo test --offline --locked -j 1 --manifest-path native/service/Cargo.toml \
  --test quorum_pool compact_repair -- --include-ignored --test-threads=1
```

Three real voters and one returning owner exercised both settings.
The streamed worker made four ByteStream read attempts including the
miss. The opt-in worker made one, the verified source. Foreground reads
and direct checks ran outside those counters. The router confirmed complete
upload status after the ticket drained. During repair a reachable, empty
owner can still report a miss to an upload status query.

A separate trial kept the exact ticket after wrong-digest and wrong-pin
proofs across retries. Wire fixtures reject partial and contradictory
replies, including a late miss. An old owner without verification support
blocks the compact attempt before mutation. A streamed retry restores the
copy. See [observed traffic and limits](LARGE_REPAIR_COST.md#measured-transfer).
Mixed-version pools, loaded repair, physical media and independent hosts
remain rollout gates.

## Rust REAPI service

For a dedicated owner, run the [large upload tests](LARGE_OBJECTS.md#verification)
and the [direct cost driver](STREAMED_OWNER_COST.md). Include the live
file-size fault in `large_interrupted`. After a later append fails, require
exact readback, action lookup and status for the earlier large object, no
publication of the interrupted upload and rejection of a new write that
could reuse every stored chunk. Separately test recovery after process loss.

On Linux with Rust 1.89 or newer, run from the repository root. Leave the inventory port unset for fixtures that parse a single gRPC address at startup.

    unset FORGE_INVENTORY_PORT FORGE_TRACK_OWNERS FORGE_RETENTION
    cd native/service
    cargo test --locked
    cargo clippy --locked --all-targets -- -D warnings
    cargo build --locked --release
    cargo tree --locked --edges normal
    cd ../..

The [direct-owner and frontend wire contracts](WIRE_CONTRACT.md#native-protocol-fixture-parity) run under the default Linux service suite.
The [Rust transport pressure fixture](TRANSPORT_PRESSURE.md) is part
of the default Linux service suite. It holds eight incomplete unary
requests and eight incomplete ByteStream Read requests across
connections in each role. The ninth call in each pool must return RESOURCE_EXHAUSTED without waiting for a message. Repeat with eight zero-window batch responses. Cancel and verify recovery and exact content. Linux reports process RSS and lifetime high water in KiB at each stage. These samples include allocator and store state.

The historical Node admission fixture was measured on `11e3180`. One debug run on a four-vCPU ARM64 Linux VM with 4 GiB RAM, tmpfs and Node 24.24.0 recorded peak values of 67,020 KiB for storage and 68,720 KiB for the frontend. RSS after recovery was 9,384 and 6,828 KiB respectively. These observations cover the original cancellation cases only.

For connection retirement, the Rust fixture runs the two roles concurrently against separate stores. Leave eight batch responses on a single socket without receive credit or client resets. Require closure after at least 45 seconds and within the 60-second test guard. The existing second socket must recover and the stored bytes must still match. Refill all eight slots on a new connection. Run `cargo test --locked --manifest-path native/service/Cargo.toml --bin forge-service admission_tests` for cancellation and DATA clone lifetime checks.

Run `cargo test --locked --manifest-path native/service/Cargo.toml --bin forge-service publication_requires_clean_request_eof` to check the generated BatchUpdateBlobs and ByteStream Write routes. After a complete message, inject CANCELLED or UNAVAILABLE into the request body. Both must leave the blob absent. A clean end must publish the exact bytes.

Run `cargo test --locked --manifest-path native/service/Cargo.toml --bin forge-service compressor` to check that one batch read can carry 4,096 digests and 4,096 compressor preferences together. Packed and unpacked preferences share a count limit. The next preference must fail before allocation. A truncated enum must fail within its own field.

Run the [frontend contract tests](FRONTEND_CONTRACT.md) from the repository root on Linux. The optional smoke command also needs Bazel 7.6.1 on PATH.

    cargo test --locked --manifest-path native/service/Cargo.toml --test frontend_contract
    bash scripts/linux-smoke.sh native/service/target/release/forge-service --frontend

Compare two frontends with direct access for capabilities, mixed batch results, ranges (including the maximum signed limit at and just before EOF), committed and missing upload status, and action dependencies. Stop the owner and require UNAVAILABLE, then reopen the same store and verify both clients reconnect. The scripted owner also checks short reads, terminal errors, incorrect committed sizes and delayed acknowledgements. Hold four reads open after the first frame. A fifth must exhaust its queue timeout without reaching the owner. Cancel the four reads. Require the owner to observe all four cancellations within 1.5 seconds, then accept four simultaneous replacements within another 1.5 seconds. Verify each replacement payload.

For the reverse direction, the scripted owner rejects four uploads before granting HTTP/2 stream credit. All four replacement reads must complete together while the rejected streams remain open. A fifth upload must fail locally without an owner request. After the owner resets the streams, another upload must reach it. Repeat with four sequential 3 MiB BatchUpdateBlobs calls while the owner withholds credit. Verify four open streams, local rejection of the fifth batch and renewed dispatch after resets. Also complete eight ByteStream reads without granting the frontend request credit. Require local rejection of the ninth and successful dispatch after resets. Require zero received upload, batch and post-warmup Read request bytes throughout. The Rust test `queued_body_cannot_pin_or_resume_an_abandoned_upload` covers cancellation before the first frame and after a prefix.

Refill all four upload, four unary and eight Read slots on the same owner connection. Withhold credit and leave the connection idle. The historical Node test timed out after 52 seconds before channel retirement was added. Require connection closure at least 45 seconds after the first request and within 52 seconds of saturation. On the new connection verify the exact sequence and decoded payloads of Read, Write, BatchUpdateBlobs and Read. Any extra owner request fails the check. Unit tests cover the lifetime of the final upload DATA slice, mixed delivery history and late socket registration.

The frontend contract test also runs two isolated stores in parallel. For each route a client advertises a zero HTTP/2 stream window and obtains four successful ByteStream response headers for a 2 MiB blob. A separate range read must fail with RESOURCE_EXHAUSTED, then return exact bytes after a 31-second wait with the original streams still open. These waits overlap the channel retirement check. Run `cargo test --locked --manifest-path native/service/Cargo.toml --bin forge-service bytestream::timed` for payload release, immediate cancellation, wakeup and terminal error checks. The Bazel replay requires a warm hit and correct output after editing the input.

The [direct-owner wire contract](WIRE_CONTRACT.md) checks the default owner before and after restart. Require separate 3 MiB batch and 16 MiB blob limits, both mapping capability bits clear, and INVALID_ARGUMENT for a declared upload one byte over the blob limit. With inventory enabled after restart, uploading a unique byte must increase the next snapshot’s indexed bytes by one while a pinned page retains the previous totals. The Rust occupancy fixture checks shared chunks, an interior hole, an uncommitted suffix, quota rejection and reopening. The client also reconciles ByteStream counters across misses, sequential reads, four concurrent ranges and invalid offsets. Rust tests force overlapping loads and verify shared buffers, error propagation, retry and independent digest sizes. Only the Rust binary is needed to serve requests.

The restarted fixture enables [ownership inspection](decisions/0005-offline-eviction.md#live-ownership-inspection). It checks a shared chunk, an invalid hash and a missing digest that becomes visible during pagination. It also replaces an action that refers to a file and a log with one that uses the same digest for both streams and the file. Check the dependency counts after a rejected update and restoration. The Rust ownership model compares raw constant blocks across surviving blobs, including repeats and a rejected batch item. It also checks the part ceiling and startup refusal after corruption.

Complete the Linux wire checks with [process loss](#native-process-loss), [offline eviction](OWNER_CAPACITY_TESTS.md#offline-action-eviction) and [short payload writes](#short-payload-write). Use the release binary built above for any example that takes a path to the service binary.

Run `cargo test --locked --manifest-path native/service/Cargo.toml --bin forge-service probe::` to check readiness. A plain HTTP listener, stalled socket or exhausted storage pool must fail. A serving owner must pass before and after storing the probe key. The chart invokes `forge-service check` on loopback port 9092. A successful check exercises gRPC and the metadata read path only.

For manual checks use an empty private directory and an available local port.

    native/service/target/release/forge-service "$(mktemp -d)" 9092

Use the same directory on restart. A fresh directory starts a new cache. See [decision 0004](decisions/0004-rust-reapi.md) for supported methods and persistence guarantees.

See [Bazel smoke](#bazel-smoke) for the 5 MiB cold, warm and edited fixture against this service.

### Direct-owner chunk mapping

Run the mapping-specific Linux tests with the locked dependencies available.

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --test chunk_mapping --test chunk_mapping_profile --test chunk_mapping_stream \
  --test register_mapping --test register_mapping_limits
CARGO_BUILD_JOBS=1 cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --bin forge-service chunk_mapping
CARGO_BUILD_JOBS=1 cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --lib register_interruption
```

Check role-specific capability flags, format refusal on wrong-profile reopen,
exact alias and parent reads, arbitrary ordered source cuts, and refused
digests or requests before clean EOF. Hold and reset the four transfer slots,
check bounded waiter refusal and unary progress, then verify no cancelled
parent was published. Inject short payload writes and uncertain index commits
and check acknowledged bytes and the unindexed tail after strict reopen.

Follow the [paired upload and strict-reopen commands](CHUNK_MAPPING.md#paired-upload-and-strict-reopen)
with a fresh pair for each shape. In the [recorded guest trial](CHUNK_MAPPING.md#recorded-upload-receipts),
each owner first took an 8,388,608-byte seed. The mapping path sent
84,839–348,370 uncompressed edit request gRPC record bytes across the three
shapes, including edit presence requests, missing-chunk uploads and
registration. The control sent 8,390,470–8,390,520 bytes for the full edit.
The control's ByteStream upload and the mapping owner's registration both
acknowledged the edit before SIGKILL. Read-only strict reopen verified both
complete parents on both owners for every shape. These figures exclude
response bytes and transport overhead. The guest recorded apparent segment
lengths separately. Index allocation, device writes and
application-client behavior remain unmeasured by that trial.

### Parallel Bazel action reuse

Run the [Rust Bazel replay](../native/service/examples/bazel-evidence/README.md#live-replay)
from the repository root on Linux. Set `BAZEL` to the installed standalone
Bazel 7.6.1 binary and restrict the test environment to loopback.

```sh
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
  --bin forge-service --example bazel-evidence
native/service/target/release/examples/bazel-evidence run \
  native/service/target/release/forge-service "$BAZEL"
```

Pass `--jobs=1` for the serialized control. The default uses three jobs.
The fixture starts a fresh server, ignores Bazel configuration files, uses
a new output base for every build, and requests all output bytes through
the remote cache.

The test checks execution logs and output bytes for three bundles. Two share an input. A separate output group adds three byte-count files. Expect zero of three remote hits cold, three of three warm, three of six on first requesting the group and six of six on repetition. Editing a leaf permits four of six hits. Editing the shared input permits two of six. A successful Bazel exit alone can hide failed uploads. Check the per-action results.

An ARM64 Linux guest with Bazel 7.6.1 and three jobs passed all six
[replay scenarios](../native/service/examples/bazel-evidence/README.md#live-replay).
They cover a single owner, strict mirrors, rolling restart, stopped and
[live expansion](BAZEL_GROWTH.md), and mirror replacement. Live expansion
also passed with one job. Each live run added a third triple, moved seven
of eighteen blobs and kept six remote hits with a new owner offline. The
edited build reused four results. Both new outputs were readable directly
from the returning owner before and after strict restart. These were
sequential builds on one physical host.

For a separate storage workload, run the
[64-action replay](../native/service/examples/bazel-evidence/COST.md).
It checks the input and output digest of every action against the actual
file bytes and checks which actions executed locally. Use dedicated disk
counters for write cost. Neither Bazel timings nor output sizes measure
device writes.

### Combined Bazel recovery trial

On Linux with standalone Bazel 7.6.1 and cached Rust dependencies, use
`CARGO_NET_OFFLINE=true ./try-forge`. Verify the shell entrypoint separately
with `sh test/try-forge/smoke.sh`. [First-build guide](FIRST_BUILD.md)

To measure elapsed seconds from launch to the first verified warm row,
including preflight, Cargo and fixture setup, use Bash:

```bash
set -o pipefail
started=$SECONDS
CARGO_NET_OFFLINE=true ./try-forge | while IFS= read -r line; do
  printf '%s\n' "$line"
  case $line in
    '  warm '*' 6 remote '*' 0 local '*)
      printf 'First verified warm build after %s seconds\n' "$((SECONDS - started))" >&2 ;;
  esac
done
```

Record whether the Cargo target started empty or already held the matching
release build. `warm` times the build phase itself. Require the final success
line and zero exit status for the full trial.

On ARM64 Linux with ext4, the full shell command passed on fresh exports
of `315f4dfb` and `df0ba15d`. The first built from an empty target directory.
The second reused compiler outputs and rebuilt the changed service. Both
ran unprivileged with native Rust and Cargo 1.101.0, GCC 12.2, cached locked
dependencies, standalone Bazel 7.6.1 and three build jobs. Each phase used a
fresh output base and verified six outputs. Phases expecting only hits
disabled uploads.

| Build | Remote hits | Local executions |
| --- | ---: | ---: |
| Cold | 0 | 6 |
| Warm | 6 | 0 |
| Owner stopped | 6 | 0 |
| Admin input edited during outage | 4 | 2 |
| Edited inputs replayed | 6 | 0 |
| After live replacement and expansion | 6 | 0 |
| After strict reopen | 6 | 0 |

Before replacement, the trial requires at least two pending repairs across
the cluster. The aggregate count does not identify which outputs need repair.
Verified reads on the same connection are sampled while awaiting maintenance.
Those samples do not establish overlap with the copy itself.

The run verified 24 assigned copies directly and a fresh frontend reported
three verified cold fills and 24 RAM hits. Cache files occupied 6,568 KiB
across 11 stores, including 596 KiB on the retired volume. The footprint
counts filesystem blocks allocated to the payload and index files. The
trial exercises process loss on one host. Independent host loss and power-loss
recovery remain open.

### Cache migration and rollback

Run `bash test/team-workspace/migration-checks-test.sh` before the
[partial workspace rehearsal](../test/team-workspace/MIGRATION.md).
The negative controls reject a missing, duplicate or wrong action identity
count. On ARM64 Linux with ext4, Bazel 7.6.1 and Rust 1.101.0, the baseline
hit on all 13 actions. The new cache served the four seeded actions and
the other nine ran locally. With that listener closed, the build completed
locally. Routing back to the original store gave 13 hits. All successful
phases matched the cold action digests, including size and algorithm,
and the materialized files matched the reference hashes. This exercises
isolated stores, without concurrent writers or remote execution.

On Linux run the [two-store rehearsal](CACHE_MIGRATION.md#run-the-plain-linux-guest-acceptance)
and keep all three journals. With Bazel 7.6.1 on ARM64, two actions hit
the previous cache, executed locally for the destination seed, then hit
the new and previous endpoints in fresh output bases. The changed-output
control failed at the seed comparison. The original store's file hashes
and change metadata stayed unchanged during that fixture.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml --example bazel-evidence migration::
```

The Linux signal tests exercise interruption during the version check,
build and output lookup. Require a failed journal entry, removal of
scratch data and exit of a cooperative detached action even when the
console capture fills. A forced process-group stop alone left a detached
action running in a manual trial. Interrupting the build leader first
allowed Bazel to reap it. Run trusted targets in disposable environments.

### Offline Bazel execution log diagnosis

Run the [first-build comparisons](FIRST_BUILD.md#cache-a-build-from-your-project)
or verify the command with local execution-log fixtures.

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --test explain_build
CARGO_BUILD_JOBS=1 cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --bin forge-service explain::
```

Require two remote hits, one local execution and one action with a changed
input in the three-action CLI fixture. Also check disk and unknown counts,
malformed-log refusal, redaction and bounded detail output. These fixtures
exercise the log reader and report. For [digest selection](CACHE_DIAGNOSIS.md#explain-a-known-output-digest),
require the exact SHA-256 and size, an unambiguous producer and a bounded
list of at most 48 changes. The CLI fixture checks that names stay out of
the report. The build and restart checks verify the actual outputs independently.

## Native process loss

On Linux, run the [durable append fault target](DURABLE_FAULTS.md). Use a local filesystem with inotify. Nine seeded trials kill a disposable server after a segment or index modification notification, or after the first response to competing singleton uploads. Each trial reopens the store, checks exact bytes and missing-blob responses, admits more objects, kills the server and verifies a second reopen.

Every acknowledged upload must survive. The eight valid items in a single interrupted batch must be either all visible or all absent. Unacknowledged singletons may commit independently. File notifications can arrive after a commit. These tests cover process loss and cannot distinguish individual sync boundaries or establish power-loss safety.

## Supervised local cluster

The [first-build guide](FIRST_BUILD.md#cache-a-build-from-your-project) uses
the managed launcher for a persistent project cache. For the earlier
three-bundle fixture, see `9b08c212:docs/FIRST_BUILD.md`. Its warm builds
disabled uploads. Try [digest lookup](CLUSTER_DASHBOARD.md) with a known
output hash. The Linux dashboard tests check
index hits, gaps, unreachable owners, terminal errors and the new assigned
group after a live append. To separate a local execution from an unavailable
remote or a missing payload, use the [diagnosis guide](CACHE_DIAGNOSIS.md).

In a single ARM64 Linux guest on ext4, Bazel 7.6.1 as an unprivileged user
produced 0/3, 3/3 and 3/3 remote hits in those phases. The 43-byte admin
bundle was indexed on all three owners. In the separate [owner lifecycle
drill](OWNER_LIFECYCLE.md), two acknowledgements admitted all eight new
blobs during one outage and queued eight repairs. Strict mode refused the
seed until the owner returned. Both runs verified 16 blobs after a stopped
replacement and 24 after live expansion, including 15 that changed groups.
The final scrub found no errors. These are process and guest disk checks
on one host. Repeat the [device measurement](MEASURING_WRITES.md) on the
intended storage before drawing conclusions about physical write costs.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service --test cluster_dashboard --test cluster_dashboard_pages \
  --test cluster_dashboard_actions --test cluster_dashboard_policy
```

For [capacity inspection](CAPACITY.md#committed-local-cluster), run the
owner protocol, placement and supervisor tests on Linux.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test pinned_capacity --test cluster_capacity --test local_cluster
```

Compare the CLI with the router's JSON and HTML views. One fixture fills
one owner to 96 bytes, leaving the other two at 64 bytes. Require zero
remaining bytes, unknown headroom while the full owner is down and zero
again after its volume returns. The CLI must print its partial result and
exit nonzero during the outage. A healthy sibling group must stay visible.

Run from the repository root on Linux with procfs mounted, a
disposable writable temp directory and the locked dependencies cached.

```sh
CARGO_BUILD_JOBS=1 cargo test --locked --offline \
  --manifest-path native/service/Cargo.toml --test local_cluster --test pinned_store
CARGO_BUILD_JOBS=1 cargo test --locked --offline \
  --manifest-path native/service/Cargo.toml --bin forge-service local_cluster::
```

Check that strict mode still stops the group after an owner exit. In
two-ack mode, check exact CAS bytes and durable repair debt while the same
router and both surviving owners remain up. A safe reopen restores only
the failed owner and allows debt to drain. Missing or substituted files
and repeat crashes within the 60-second budget leave the owner offline.
Check that the launcher creates no replacement store and rejects a
substituted index even with the expected member ID. Verify that early
shutdown and a root change while waiting for replacement readiness both
reap the tracked child. Router loss, root identity loss and a second
simultaneous managed owner outage must stop the launcher. A cold
launcher restart must refuse if any committed owner is unavailable.

Run the ignored drill separately to exercise the real 60-second retry.

```sh
CARGO_BUILD_JOBS=1 cargo test --locked --offline \
  --manifest-path native/service/Cargo.toml --test local_cluster \
  delayed_return::restored_owner_rejoins_after_delayed_retry_and_drains_debt \
  -- --ignored --exact
```

The drill restores the original volume and checks that the replacement
uses the original owner ID and files, verifies both prior and degraded
write bytes, and waits for repair debt to drain while the router and
surviving owners keep their process identities. These expectations cover
one Linux host. See the [foreground runbook](LOCAL_CLUSTER.md).

An ARM64 Linux guest run of the quickstart seeded eight 128 KiB blobs
and checked every byte before and after a strict restart. The live append
scanned eight objects, moved three and wrote nine destination copies.
Both triples reported full health at generation two. The client verified
the same eight objects after the append and again after a second strict
restart. All six owners shared a physical host.

## Persistent volume recovery

Run on Linux from the repository root. For the offline chart check, use
Helm 3 on `PATH` and [cache the locked Cargo dependencies](TOOLING.md#offline-helm-checks).

```sh
cargo test --locked --manifest-path native/Cargo.toml --no-default-features --lib
cargo test --locked --manifest-path native/service/Cargo.toml --lib --bin forge-service \
  --test strict_reopen --test authority_volume_recovery --test volume_pressure
cargo build --locked --manifest-path native/service/Cargo.toml --example pressure-reopen
cargo run --locked --offline --manifest-path native/Cargo.toml --no-default-features \
  --example helm-check -- chart
```

The tests distinguish an uninitialized path from a committed volume, verify identity and receipt preservation, exercise missing and mismatched metadata, and check gRPC reserve refusals across restarts with and without retention. Run the [full disk drill](VOLUME_RECOVERY.md#full-disk-drill) separately on a disposable filesystem. The ordinary test suite never fills the host filesystem.

## Index sync failures

Run `cargo test --locked --lib failed_` in `native/service` on Linux. A test backend wraps redb’s file backend and returns an error immediately before or after a selected real sync. The original twelve cases cover batch publication, action replacement and both eviction phases after one-phase and two-phase commits. An error before sync leaves writes in the OS page cache. An error after the final sync tests a lost acknowledgement. Neither simulates power loss.

The handle must reject new index operations, including trimming. Before reopening, check that the physical suffix remains intact. Reopen, verify the complete recovered revision, audit the payload and action references, then trim twice. The second trim must reclaim zero bytes.

Run `cargo test --offline --locked --lib post_payload_index` in `native/service` on Linux for redb page-write failures before commit. The fixtures force dirty-page writes while admitting standard and large CAS data after payload sync and while staging an action replacement. Check a single restart signal, unchanged acknowledged bytes after strict reopen, and a successful retry. Check that invalid input and quota refusals send no restart signal. At exact quota the standard CAS case requires audited offline trim, and the large CAS case recovers the unpublished suffix during exclusive reopen.

The same command also exercises four compaction failures. Inject an error immediately before or after each of the two index syncs while moving two distinct 4 KiB chunks. Both the source and destination bytes must survive the error. Require either the complete original layout or the complete relocated layout on reopen. Losing the acknowledgement after the final sync must retain the relocated layout. Trim, retry compaction if needed, refill to capacity and reopen to check retained bytes and the action result.

Run `cargo test --locked tail_` in `native/service` for [selected tail reclamation](decisions/0005-offline-eviction.md#reclaiming-a-selected-tail-in-an-open-store). Verify shared chunks, duplicate references, action replacement, insufficient recovery, corruption and a pinned page across refill. Errors before and after each eviction sync must preserve the physical suffix until reopening. Audit after recovery and repeat the eviction.

## Tail reclamation cost

On Linux, run `cargo run --locked --release --manifest-path native/service/Cargo.toml --example tail_bench -- 6 > tail.jsonl` with `TMPDIR` on the test filesystem. Version 1 compares full offline eviction with tracked eviction for one and 512 surviving 60 KiB objects. Each fresh store runs five cycles of appending and removing one distinct 60 KiB victim. Reopen, verify each remaining byte and audit the index. The two orders alternate across six pairs.

Report the median of each trial’s five eviction times separately from the initial ownership audit. For total cost sum setup and all five append and eviction times per trial. The Linux `rchar` delta includes metadata reads and measurement overhead. The no-op probe goes to stderr. Neither logical reads nor elapsed time measure physical device traffic.

Six pairs on a shared Linux overlay with Rust 1.100.1 verified all 6,156 surviving objects after reopening. Median times in milliseconds follow. Totals include tracked setup. The workload has no action rows, no competing requests and always selects a reclaimable tail.

| Survivors | Mode | Setup | Evict one | Five cycles with setup |
| ---: | --- | ---: | ---: | ---: |
| 1 | Offline | — | 1.61 | 14.21 |
| 1 | Tracked | 0.17 | 1.41 | 13.94 |
| 512 | Offline | — | 95.44 | 476.66 |
| 512 | Tracked | 107.63 | 1.71 | 157.14 |

For 512 survivors, tracked setup ranged from 75.68 to 175.51 ms. Per-trial median append time increased from 1.80 to 1.92 ms across trials. Eviction read about 31.6 MB offline and 62 kB tracked by `rchar`. The setup cost can outweigh the savings on a single eviction.

### Writer wait v1

Test whether sustained verified reads delay exclusive access during repeated tail replacement. Separate time waiting for the write lock from time holding it through storage commits. Run on an otherwise idle Linux host. Use a private temporary directory on the filesystem under test and retain the raw samples.

    cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
      --example writer_wait --example writer-wait-replay
    bin=native/service/target/release/examples/writer_wait
    timeout 600 "$bin" 6 continuous > continuous.jsonl
    timeout 600 "$bin" 6 paced > paced.jsonl
    native/service/target/release/examples/writer-wait-replay < continuous.jsonl
    native/service/target/release/examples/writer-wait-replay < paced.jsonl

Each fresh store starts with a stable object and one replaceable tail. All three possible objects are 256 KiB. The writer alternates two tail digests for 128 replacements under the same exclusive lock used by the service. Readers check the current tail and stable object and require the retired digest to be absent under a single shared lock. Count interior generations separately so reads made only before or after replacement cannot establish contention.

The workload measures the library lock and storage path. It excludes RPC queues, automatic victim choice, action invalidation and storage device telemetry. A process failure between eviction and replacement can leave neither tail present. The two commits do not provide atomic replacement across a crash.

Six rounds cover each permutation of 0, 1 and 4 readers once. Continuous writers immediately prepare the next replacement. Paced writers request a 1 ms sleep after releasing the lock between replacements. The pause contributes to elapsed time only. Wait spans the write lock call. Hold ends just before unlocking. The validator checks the 128 raw samples per distribution against nearest-rank percentiles. A trial has insufficient coverage if any reader misses every interior generation or if readers collectively miss one of the two tails. The reader pressure limit is 30 seconds from before thread startup. The validator reports insufficient and late trials separately, excludes both from latency summaries and exits unsuccessfully on timeout. Use the external process limit for blocked I/O.

One local release run used Rust 1.101.0 for aarch64-unknown-linux-musl on Linux 7.3.9 with four virtual CPUs, 4 GiB RAM and tmpfs. Values below are medians of per-trial p99 in milliseconds. Ranges show minimum and maximum per-trial p99 wait. The trials were run in profile order.

| Profile | Readers | Usable | Wait p99 | Wait range | Hold p99 |
| --- | ---: | ---: | ---: | --- | ---: |
| Continuous | 0 | 6/6 | 0.000167 | 0.000167–0.000167 | 1.674 |
| Continuous | 1 | 0/6 | — | — | — |
| Continuous | 4 | 2/6 | 1.257 | 1.253–1.261 | 1.678 |
| Paced | 0 | 6/6 | 0.001 | 0.000916–0.021 | 2.220 |
| Paced | 1 | 6/6 | 0.926 | 0.867–0.968 | 1.686 |
| Paced | 4 | 6/6 | 1.771 | 1.572–1.896 | 1.733 |

No deadline expired. A single reader observed zero interior generations in every continuous trial. With four readers only rounds 1 and 5 qualified, with only 8–16 total interior snapshots per qualifying trial. An earlier continuous-only pilot also produced zero usable single-reader trials and two usable four-reader trials. Low measured wait can coincide with near-total reader exclusion. The paced runs demonstrate contention under a different arrival pattern. They do not resolve fairness or establish an NVMe service budget.

### Paired lock comparison v2

Run the same writer workload with the existing standard library lock and Tokio 1.55.0 blocking lock calls on dedicated threads. Each width runs the two implementations on fresh stores. Odd rounds run the standard lock first, even rounds reverse that order. Build the release example as above.

    bin=native/service/target/release/examples/writer_wait
    timeout 1200 "$bin" 6 continuous paired > continuous-pair.jsonl
    timeout 1200 "$bin" 6 paced paired > paced-pair.jsonl
    native/service/target/release/examples/writer-wait-replay < continuous-pair.jsonl
    native/service/target/release/examples/writer-wait-replay < paced-pair.jsonl

On the same ARM64 Linux VM configuration as v1, no trial timed out. The table includes every trial when counting snapshots, finding the range of distinct interior generations per reader and computing median elapsed time for 128 replacements. Only trials with sufficient coverage contribute to the median of per-trial writer wait p99. All times are milliseconds.

| Profile | Readers | Lock | Snapshots | Generations per reader | Elapsed | Usable | Wait p99 |
| --- | ---: | --- | ---: | --- | ---: | ---: | ---: |
| Continuous | 1 | Standard | 0 | 0 | 196.0 | 0/6 | — |
| Continuous | 1 | Tokio | 762 | 127 | 311.2 | 6/6 | 1.034 |
| Continuous | 4 | Standard | 40 | 0–3 | 199.7 | 2/6 | 1.252 |
| Continuous | 4 | Tokio | 3,048 | 127 | 381.6 | 6/6 | 2.220 |
| Paced | 1 | Standard | 1,522 | 127 | 436.1 | 6/6 | 0.898 |
| Paced | 1 | Tokio | 1,521 | 127 | 436.8 | 6/6 | 0.901 |
| Paced | 4 | Standard | 4,243 | 127 | 479.1 | 6/6 | 1.655 |
| Paced | 4 | Tokio | 4,221 | 127 | 471.2 | 6/6 | 1.711 |

Without readers the continuous medians were 193.8 and 193.5 ms respectively. With four readers Tokio let each reader observe every interior generation while nearly doubling elapsed time for continuous writers. With paced writes both locks gave all readers full coverage. This experiment does not justify replacing the service lock. A candidate must preserve fail-closed behavior after writer panic and handle queued admission, cancellation and inventory snapshots. Measure both reader and writer latency on mixed real builds before choosing.

## Verified native reads

Run the [Linux ARM64 owner comparison](ARM_OWNER.md) with one client for
both builds. Check the persisted bytes and action in both directions before
timing warmed singleton requests. In `native/service`, run
`cargo test --locked --offline --example guest-load --test owner_read_transfer`.
The latter test changes a warmed payload while keeping the process and
connection alive. It requires a data-loss status for that payload and
unchanged item outcomes for independent reads.

Run `cargo run --locked --release --manifest-path native/service/Cargo.toml --example read_bench` on Linux. Workload v1 checks seed-42 fixtures against fixed digests, warms each size and compares every timed result byte for byte. Alternate the two release binaries six times on an otherwise idle host. For a base without the example, copy the same example into both checkouts. Report medians across trials. The procfs thread read count excludes the observation itself. It measures calls, not physical disk access.

Against 6dce0a5 on a shared Linux overlay filesystem, adjacent reads alone reduced calls per 4 MiB object from 47 to one but throughput fell from 481 to 468 MiB/s. In a separate six-pair run with verified manifest reuse, the baseline delivered 477 MiB/s and the candidate 839 MiB/s. Median latency fell from 8.18 to 4.49 ms. Each large trial has only 32 samples. The single-chunk 60 KiB case measured 965 and 992 MiB/s with one read per object in both versions. Treat that small difference as inconclusive. These warm store measurements exclude gRPC and eviction.

## Durable admissions over gRPC

Build the two service release binaries from separate revisions. On Linux, build the Rust trial runner and its sibling RPC client into the same release examples directory. Use an existing private directory on the test filesystem for `TMPDIR`.

    cargo build --locked --release --manifest-path native/service/Cargo.toml --example admission-trial --example rpc-replay
    TMPDIR=/absolute/path/to/scratch native/service/target/release/examples/admission-trial \
      /path/to/baseline /path/to/candidate > admissions.jsonl

Version 1 alternates six pairs with fresh 192 MiB stores. Each process receives distinct 60 KiB objects over one loopback channel. Time 128 calls each at widths one and sixteen after 16 and eight warmup calls respectively, then 512 warm reads after 32 warmup reads. Per-RPC latency runs through receipt of the decoded reply. Timed phase elapsed includes response verification and excludes warmup. The runner terminates the server, reopens the store and verifies all 2,320 objects. A failure stops the run. Confirm twelve rows and compare medians by binary, operation and width. Use the same driver build for both arms. Each row identifies the two service binaries and the RPC client by hash. Linux procfs CPU samples report server and client separately. The restart check does not simulate power loss.

A historical six-pair development run against `6dce0a5` used the same v1 request sequence and restart checks on shared Linux overlay storage. The Node client was subsequently packaged with independent proto loading. The Python runner and Node client are available in the [grouped-write checkout](https://github.com/desponda/forge-cache/tree/785dc4d785f885f2005cc02e4e45cd05d6c659b3) at `scripts/admit.py` and `tools/admit.mjs`. All 27,840 reopened blobs matched. Median trial results follow.

| Workload | Blobs/s before → after | RPC p50 ms | RPC p95 ms | RPC p99 ms |
| --- | --- | --- | --- | --- |
| Singleton upload | 299 → 316 | 2.95 → 2.68 | 5.63 → 5.25 | 9.88 → 11.10 |
| 16-blob upload | 470 → 1,306 | 30.33 → 10.94 | 51.17 → 19.70 | 92.64 → 32.13 |
| Hot read | 741 → 820 | 0.94 → 0.92 | 2.39 → 2.31 | 6.40 → 5.22 |

The grouped upload benefit was larger than the singleton change. Singleton upload p99 regressed. With only 128 calls per write trial this percentile is sensitive to individual stalls. Investigate concurrent singleton requests and durable sync cost on NVMe before drawing conclusions about sustained latency.

### Chunk digest reuse

Run the v1 comparison above against `aac72a5` to measure the cost of hashing new chunks again after sync. Compare server CPU per MiB of uploaded data and report wall time separately. The extra pass touches only new chunks, so repeated uploads exercise a different path. Disk sync can dominate small uploads.

The service tests cover the 64-chunk group boundary with a rejected item and
the 4 MiB boundary with repeated and shared chunks. They check physical
payload order and reject corrupt reused chunks before appending. See
[grouped payload appends](#grouped-payload-appends) for faults during writes
and publication.

## Queued fresh ByteStream uploads

On Linux, run from the repository root with the locked dependencies cached.

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --bin forge-service updates::
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --lib fresh_group_failure
```

The stream fixtures hold the store gate to establish queue order. They verify
grouping of fresh streams without crossing a unary job, strict reopen with
exact bytes, and separate outcomes for invalid digests, indexed duplicates,
stored corruption, reserve refusals and cancelled calls. The fallback tests
hold the next admission and require the first reply from either the dispatcher
or a follower. They check that a requeued suffix keeps independent commits
after a cancellation and a new arrival. The wakeup and unwind tests also check
that ready replies survive a later blocked or poisoned writer and that a failed
election releases unscheduled jobs. The library fixture proves an earlier
quota refusal stays independent of a later index failure. Use the
[payload and index fault checks](#grouped-payload-appends) to repeat the sync
and recovery tests.

Follow [the paired fresh-upload protocol](FRESH_UPLOADS.md#reproduce-and-audit)
for release timings, guest device counters and strict readback. Keep one-,
four- and eight-lane results distinct and preserve failed trials. The recorded
comparison applies to the older measured candidate. The corrected FIFO
fallback needs a new matched run. The fresh ByteStream workload is separate
from the historical singleton BatchUpdateBlobs replay below.

## Concurrent singleton uploads

For standard-owner `BatchUpdateBlobs`, the admitted worker validates input
hashes before enqueueing the whole request. Compare duplicate and fresh
128 KiB batches under concurrency. Record end-to-end latency alongside
lock and queue timing because the existing flush counters start after this
input work. The prepared batch tests check item positions, stored corruption
and redb quarantine. The queue tests cover FIFO and retaining-owner admission.

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --lib prepared_batch_
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --bin forge-service updates::
```

Use the same release examples and test filesystem as the serial trial.

    TMPDIR=/absolute/path/to/scratch native/service/target/release/examples/admission-trial \
      --concurrent /path/to/baseline /path/to/candidate > concurrent.jsonl

Workload v2 uses one loopback channel, one outstanding singleton per lane, 64 warmups and 512 timed uploads. Each lane visits its own deterministic partition of distinct 60 KiB blobs. Each of six pairs rotates the order of 1, 4 and 8 lanes and alternates server order. Check all 36 rows, including 576 verified blobs per reopen. Compare medians of the trial statistics by lane count.

At eight lanes, even a same-binary trial can return gRPC `RESOURCE_EXHAUSTED` with the message `RPC capacity exhausted`. The owner shares eight unary permits across requests and retains permits through response delivery. Any refusal, including during warmup, fails the run. Keep the original lane counts and retry-free workload. Save stderr and any emitted rows as failure evidence and require all 36 verified rows and a zero exit status for a successful comparison. The failure diagnostic identifies the round, arm, stage, phase, lane, operation and request index when an RPC fails.

The Linux ARM64 replay with the original response wrapper had one complete
36-row run and two runs that stopped at a capacity refusal. One failed in
round one. The other failed in round four on measured request 483, lane
three, with eight lanes. Both used the same owner executable for the two arms.
Five independent lifetime assertions failed before the
[terminal response change](TRANSPORT_PRESSURE.md#terminal-response-ownership).
The isolated fix at `5bbe542` completed three same-binary runs with 108
rows, 55,296 measured uploads, 62,208 verified objects after reopen and zero
reported errors. The subsequent integrated run completed both the 12-row
serial and 36-row concurrent matrices with 48,576 reopened objects. These
checks establish local behavior on a temporary filesystem. They provide no
paired speedup estimate or guarantee against overload.

An initial dedicated writer improved eight-lane throughput but reduced single-lane throughput from 297 to 261 uploads/s. The next experiment kept the uncontended write on its original worker. A historical development run against `e7d926d` measured the following on shared Linux overlay storage. The Node client used the same fixture and partitioning before integration into the Python runner. Both historical drivers are available in the [contended-commit checkout](https://github.com/desponda/forge-cache/tree/e46ada0b440a27facf2db7230b57c212b79694a8).

| Lanes | Uploads/s before → after | p50 ms | p95 ms | p99 ms | Server CPU µs/upload |
| --- | --- | --- | --- | --- | --- |
| 1 | 341 → 349 | 2.48 → 2.42 | 4.92 → 4.94 | 10.43 → 9.83 | 947 → 908 |
| 4 | 461 → 603 | 7.32 → 5.63 | 15.99 → 13.50 | 26.11 → 18.61 | 1,074 → 820 |
| 8 | 439 → 740 | 15.80 → 8.86 | 31.83 → 17.99 | 52.41 → 29.43 | 1,143 → 713 |

All 20,736 reopened objects matched. Single-lane throughput ranges overlap. The worst eight-lane trial regressed from 66.98 to 119.72 ms p99. Median peak server RSS at eight lanes increased from 8,838 to 9,544 KiB. Investigate tail variability under sustained contention before extrapolating to deployment hardware.

## Short payload write

On Linux, run the [durable append fault target](DURABLE_FAULTS.md). The test applies a file size limit to a disposable child after checking its inherited signal disposition. The configured file size limit permits a 3 MiB acknowledged prefix plus 393,216 bytes of an interrupted four-item upload. Check that the prefix survives, no interrupted item is visible, and the abandoned suffix remains charged until [offline trim](decisions/0005-offline-eviction.md). A repeated trim must reclaim zero. All retries must survive reopening. This injects EFBIG after a short write. Even a new manifest reusing only acknowledged chunks must fail until reopen. The same command also checks server shutdown after index writeback fails. It lowers the limit on a disposable running child after an acknowledged action update. A zero file size limit blocks replacement of the inline action without writing the segment. Require a failed RPC, the restart diagnostic and exit code 1 within five seconds of the RPC error. Reopen without the limit, verify the original action and output, then retry. These cases do not simulate a full disk or a failed index sync.

## Segment I/O errors

Run on Linux with a trusted private temporary directory and permission to trace child processes. Tested with strace 6.13.

```sh
cargo run --locked --manifest-path native/service/Cargo.toml --example segment_fault
```

Each child receives one EIO on the payload file. A failed append sync (`fdatasync`) leaves three unpublished bytes. A failed `ftruncate` after eviction leaves four unindexed bytes. A failed `fsync` after truncation leaves no suffix visible on process exit. Both eviction cases must retain the committed deletion. The test checks the trace, rejects further writes and maintenance, verifies retained data and its dependent action, then reopens, audits, trims and retries. These outcomes describe process exit with an injected syscall failure. Power loss and actual device writeback errors remain untested.

Three more children exercise [direct gap reuse](#direct-gap-reuse). Fail the first positional write, the second write or the subsequent sync. The replacement bytes visible in the file must span zero, 256 KiB or all 260 KiB respectively. In every case the replacement must remain absent from the index. Check the surrounding blobs and retained action, reject further writes, reopen and retry, then verify every object after another reopen.

### Grouped payload appends

Run on Linux with the locked dependencies cached.

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked --manifest-path native/Cargo.toml \
  --no-default-features --lib segment::transaction_tests
CARGO_BUILD_JOBS=1 cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --test append_windows
CARGO_BUILD_JOBS=1 cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --test durable_append_faults second_append_group_short_write_preserves_the_committed_prefix
CARGO_BUILD_JOBS=1 cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --lib lost_index_sync_reply_preserves_the_entire_multigroup_append
```

The segment fixture injects failures in a later write group and immediately
before and after the final payload sync. It checks fencing through a swallowed
error or unwind, prior-prefix reads and the actual length at reopen. The
buffered-owner fixture verifies exact segment order, partial sharing and the
byte and reference quotas across strict reopen. The child-limit fixture forces
a short write in the second group and requires the pending blob and its
partial bytes to stay unpublished until audited trim and retry. The redb
fixture loses the acknowledgement after index sync and requires the full
object to survive with zero bytes reclaimed by trim.

The [staged group-sync pairs](STREAMED_OWNER_COST.md#staged-transaction-group-sync)
compare the old per-group sync with one final payload sync. Guest block
counters sample the RPC window at the virtual device. Keep those counters
separate from application sync calls and use the
[dedicated owner checks](LARGE_OBJECTS.md#verification) for large-profile
recovery. Power-loss recovery requires separate storage qualification.

## Direct gap reuse

Check [tracked interior removal](decisions/0005-offline-eviction.md#reclaiming-an-interior-span-in-an-open-store) on Linux from the repository root.

    cargo test --locked --manifest-path native/service/Cargo.toml --test tracked_gap --test tail_reuse
    cargo test --locked --manifest-path native/service/Cargo.toml --bin forge-service paused_stream_survives
    cargo test --locked --manifest-path native/service/Cargo.toml --lib tracked_gap_fault
    cargo test --locked --manifest-path native/service/Cargo.toml --lib exclusive_half_blocks

Verify unaligned neighbors, shared and repeated references, action replacement and sixteen successive replacements with concurrent readers in a full store. Pause a ByteStream response across reuse, verify the original bytes and check cancellation releases capacity. Inject an inconsistent extent after audit and require inspection, admission of a new reference and both removal paths to fail without changing the segment. The independent bitmap covers 1,024 combinations of exclusive half-blocks. Inject failure before and after each of two commit syncs with either previous commit mode. Require unchanged segment bytes, blocked reuse until reopen and exact surviving data and dependencies after refill.

On Linux, use private disposable directories with strace. The example leaves each directory available for inspection.

```sh
cargo test --locked --manifest-path native/Cargo.toml gap
cargo test --locked --manifest-path native/service/Cargo.toml --lib gap
cargo build --release --locked --manifest-path native/service/Cargo.toml --example gap_bench
bin=native/service/target/release/examples/gap_bench
for mode in gap compact put; do
  dir=$(mktemp -d)
  "$bin" seed "$dir"
  strace -qq -P "$dir/payload.v1.seg" -e trace=pwrite64,fsync,fdatasync,ftruncate "$bin" "$mode" "$dir"
done
```

Seed three distinct 256 KiB chunks, an action referring to the last chunk and an eviction of the middle chunk. Exclude seeding. Sum successful payload `pwrite64` return values. On local Linux overlay storage, gap reuse wrote 262,144 bytes once. Compaction followed by append wrote 524,288 bytes across two calls and truncated once. Ordinary put rejected the upload without writing payload. Each mode reopened and verified the layout, blobs and action. These counts exclude index writes, filesystem metadata and device amplification. Tracing affects timings. This fixture provides an exact aligned fit.

An unaligned fixture places 4,097 bytes and 17 bytes in three free blocks, reopens and fills a fourth block. Verify exact indexed bytes, unchanged neighbors and padding, and rejection when only partial blocks remain. The tests also cover pinned inventory, invalid sizes, tail shrink followed by append, readback failure and an error on either side of the index sync. Require a fresh ownership audit before reusing space after a failed commit.

The grouped placement fixture mixes one retained chunk, two new chunks and one repeated reference. The two new chunks occupy 20,479 bytes of a 20 KiB gap. Check the remaining byte and both neighbors, even when the first chunk alone would fit at the end of the segment. Repeat with a smaller gap, too many chunks, too many bytes and a failure before or after index sync. Reopen and require either the complete new object or a miss.

## Frontend read bursts

Run the v1 loopback workload on Linux from the repository root with storage overrides unset.

    cargo build --locked --release --manifest-path native/service/Cargo.toml --bin forge-service --example rpc-replay
    FORGE_SHARE_READS=0 native/service/target/release/examples/rpc-replay bursts native/service/target/release/forge-service
    FORGE_SHARE_READS=1 native/service/target/release/examples/rpc-replay bursts native/service/target/release/forge-service

Run `cargo test --locked --manifest-path native/service/Cargo.toml --bin forge-service frontend::batch` for deterministic overlap. The handler test polls both requests before dispatch and counts owner operations with and without leader cancellation. The [frontend contract tests](FRONTEND_CONTRACT.md) also require DATA_LOSS on malformed singleton replies with sharing enabled. A new read after dispatch must not inherit an older pending miss.

Use the same release replay driver for both arms. Start at least six fresh pairs, alternating arm order. Collect one JSON line per invocation. The driver starts one storage owner with metrics and one frontend. It uploads four deterministic blobs per size (seed 42) directly to the owner. A single gRPC channel carries four simultaneous singleton BatchReadBlobs calls through the frontend, rotating the key between bursts. Compare four requests for one digest with four different digests. Each cell runs four warmup bursts and 32 measured bursts. The driver waits for all four responses and verifies their bytes before the next burst.

For each size and pattern, report successful owner calls, verified bytes and the median and range of each latency percentile across trials. Rust RPC times run through receipt of the decoded reply. Cell elapsed time includes client verification. The 128 samples per cell give a noisy p99. Each distinct-key cell must reach the owner 128 times. The same-key count can range from 32 to 128 depending on overlap. Check that hits equal calls and bytes equal calls times object size. These counters cover origin traffic only. This synthetic workload does not measure disk writes or predict a real build's hit rate.

### Why sharing defaults to off

In six historical alternating pairs on a shared Linux host, the forwarding baseline and the prototype with sharing and immutable response buffers each served 3,072 measured reads. The prototype preceded the runtime switch. Trials used the v1 request pattern above, Node 24.22.3 and release builds. Node RPC times ended at callback execution, so checking earlier replies on the same event loop could delay later callbacks. No project builds ran during these pairs. Each row gives six prototype owner call counts and the medians of per-trial client percentiles in milliseconds. Each baseline cell made 128 owner calls.

| Bytes | Pattern | Prototype owner calls by trial | p50 baseline → prototype | p95 | p99 |
| --- | --- | --- | --- | --- | --- |
| 4096 | same | 43, 42, 42, 45, 41, 42 | 5.10 → 5.09 | 10.27 → 10.32 | 12.19 → 31.89 |
| 4096 | distinct | 128, 128, 128, 128, 128, 128 | 5.40 → 5.36 | 10.18 → 12.06 | 19.16 → 17.01 |
| 1048576 | same | 47, 45, 49, 42, 46, 42 | 59.17 → 54.36 | 102.63 → 101.90 | 161.08 → 127.73 |
| 1048576 | distinct | 128, 128, 128, 128, 128, 128 | 65.77 → 66.79 | 137.10 → 122.31 | 178.72 → 175.25 |

Every payload matched. With different keys, combined owner and frontend CPU per cell rose by 14% at 4 KiB and 9% at 1 MiB in the median (Linux task scheduling runtime, excluding client CPU). With one repeated key, it fell by 33% and 44%. The 4 KiB repeated-key p99 ranged from 11.44 to 28.64 ms at baseline and 8.15 to 161.14 ms with sharing. Investigate hashing cost and scheduling under mixed workloads before changing the default.

### Sharing off and on in the same release build

The historical follow-up used one release binary for both settings (SHA-256 `83acbd00eff3ffdbacb226fb922c22fb5998cc0c97bc8de74c60bc309cc75461`). Six pairs alternated the order of `FORGE_SHARE_READS=0` and `1` on the frontend. Each trial started a fresh owner and frontend on Linux loopback. Node 24.22.3 sent the v1 bursts above over one channel, with four warmups and 32 timed four-way bursts per cell. All 6,144 timed responses matched their expected digests and bytes. [PR #60](https://github.com/desponda/forge-cache/pull/60) · [Historical burst driver](https://github.com/desponda/forge-cache/blob/53d9d35a41c7d95e8e999299ee173a6001fde967/tools/frontend-bursts.mjs)

Owner calls are listed in pair order. Each timing is the median [minimum–maximum] across six trials in milliseconds. Client percentiles use nearest rank over 128 RPCs per trial. CPU sums owner and frontend task scheduling time per trial, excluding the client. The separate measurement harness sampled Linux /proc task schedstat counters before and after each cell. The Rust burst driver reports RPC timings and storage counters.

| Size | Keys | Sharing | Owner calls | p50 | p95 | p99 | CPU |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 4 KiB | same | off | 128, 128, 128, 128, 128, 128 | 4.16 [3.99–5.08] | 8.11 [7.17–27.19] | 10.73 [7.70–60.54] | 84.32 [73.91–116.37] |
| 4 KiB | same | on | 40, 47, 51, 42, 50, 47 | 4.13 [3.65–5.34] | 9.24 [6.84–32.47] | 11.17 [8.58–136.00] | 58.64 [40.33–82.46] |
| 4 KiB | distinct | off | 128, 128, 128, 128, 128, 128 | 5.72 [5.07–6.02] | 17.18 [7.79–52.18] | 19.98 [9.01–103.54] | 100.93 [71.60–137.10] |
| 4 KiB | distinct | on | 128, 128, 128, 128, 128, 128 | 4.41 [4.06–4.91] | 8.29 [7.23–11.68] | 11.86 [10.69–14.20] | 78.32 [71.51–108.15] |
| 1 MiB | same | off | 128, 128, 128, 128, 128, 128 | 56.75 [49.72–61.52] | 100.68 [93.86–111.79] | 149.34 [130.79–251.20] | 1379.90 [1248.78–1572.04] |
| 1 MiB | same | on | 40, 40, 40, 51, 50, 44 | 44.54 [42.00–53.72] | 76.58 [65.18–147.92] | 89.13 [83.32–203.13] | 767.66 [658.50–848.25] |
| 1 MiB | distinct | off | 128, 128, 128, 128, 128, 128 | 58.37 [52.91–68.92] | 109.14 [93.74–215.28] | 174.99 [127.99–295.92] | 1573.75 [1342.50–1877.55] |
| 1 MiB | distinct | on | 128, 128, 128, 128, 128, 128 | 53.62 [51.15–59.18] | 91.51 [81.13–108.79] | 124.53 [104.06–152.32] | 1609.74 [1463.99–1762.60] |

Sharing reduced same-key owner calls from 768 to 277 at 4 KiB and to 265 at 1 MiB. At 4 KiB the same-key median p95 and p99 rose, and the slowest trial’s p99 reached 136 ms. At 1 MiB the same-key p95 median fell but its maximum rose from 111.79 to 147.92 ms. With distinct 1 MiB keys, median frontend CPU rose from 842.84 to 1,035.24 ms and combined CPU increased 2.3%.

The host had shared CPU and no concurrent project builds. Short synchronized bursts over loopback make overlap and tail latency sensitive to scheduling. Distinct-key owner counts stayed constant despite timing changes. Keep sharing opt-in pending mixed-load trials.

## Retention replay v1

Run on Linux from the repository root. The example uses private disposable stores and the service library. It never starts a server.

    cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
      --example retention_bench --example retention-model
    native/service/target/release/examples/retention-model \
      native/service/target/release/examples/retention_bench

The model starts the benchmark separately for each policy. It prints one JSON
row per policy after validating the complete benchmark report.

The replay compares FIFO and second chance over the same 86 requests. A hit sets one volatile bit in second chance. When choosing a victim, clear a set bit and move that entry to the back. Stop at the first clear bit. New entries start cold. At most twelve entries fit and at most thirteen inspections select one victim. Both policies use offline eviction. Timings would include maintenance work that cannot run on the service request path.

Each ID produces one unique aligned blob, 8 KiB for even IDs and 4 KiB for odd IDs. Reserve 48 KiB for payload and 128 bytes for four synthetic direct action results. Reinstall the corresponding action on admission of IDs 0 through 3. First reuse IDs 0 and 1 between cold requests, then scan twelve new objects and revisit that pair. Finally shift demand to IDs 2 and 3. Carry both placement and policy state across phases.

Count hits only after verifying the bytes. Admitted bytes measure logical miss traffic. They exclude metadata, device amplification and sync cost. Peak hole bytes measure unused interior space after completed requests. A fragmented rejection counts an unsuccessful placement with enough total free payload bytes. One request can require several eviction attempts. Compare these counters with the independent block model and verify the final store after reopening.

A release build on ARM64 Linux with tmpfs matched the model for both policies. The SHA-256 of the request IDs as raw bytes was `45a66c1562c118516ce64cc32004e2ef6c6a6172510fa9fc13d1bf678252083e`.

| Policy | Hits by phase | Hit KiB | Admitted KiB | Evictions | Invalidations | Peak hole KiB | Fragmented rejections | Rotations |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| FIFO | 20 / 0 / 20 | 240 | 276 | 38 | 8 | 8 | 3 | 0 |
| Second chance | 22 / 0 / 22 | 264 | 252 | 34 | 4 | 4 | 2 | 8 |

Second chance saved four misses and invalidated four fewer actions. Its eight rotations brought total victim inspections to 42 versus 38 for FIFO. Neither policy retained the first hot pair through the scan. Both ended with the same eight residents. The trace has no shared chunks and uniform action fanout among the four library objects. Keep victim selection offline until tests cover shared ownership, concurrent readers and bounded writer stalls.

### Shared retention v2

Use the same release build and ordered requests as v1. Run both policies against fresh stores with the shared profile.

    native/service/target/release/examples/retention-model \
      native/service/target/release/examples/retention_bench shared

The 4 MiB segment holds sixteen 256 KiB blocks. Each object starts with a prefix shared by IDs with the same remainder modulo four. Even IDs then have two private blocks, odd IDs one. Synthetic direct action counts for IDs 0 through 3 are 3, 1, 1 and 3. Reserve a further 256 bytes for those action results.

After each eviction the model derives reachable blocks from surviving manifests. Losing the final owner of a prefix can increase the next reservation. The missing blocks must fit as a group at the tail or inside one audited gap. Count newly placed chunk bytes at each successful admission, including a reinserted chunk if its previous owners were all evicted. This excludes action and index writes. Device write amplification still requires hardware measurements.

Two ARM64 Linux release runs on tmpfs matched the independent model exactly. The Rust replay checks chunk boundaries, indexed bytes, direct action invalidations and surviving manifests and dependencies after reopening.

| Policy | Hits | Hit MiB | Logical admission MiB | New chunk MiB | Evictions | Invalidations | Peak hole MiB | Fragmented rejections |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| FIFO | 38 | 23.75 | 30 | 19.5 | 40 | 20 | 1.75 | 15 |
| Second chance | 44 | 27.5 | 26.25 | 17 | 34 | 8 | 0.75 | 6 |

The scan reversed part of the gain. Both policies missed all fourteen requests in that phase, but second chance placed 22 blocks versus 21 for FIFO. Across the trace it placed ten fewer blocks. This small deterministic experiment rebuilds ownership offline. It cannot predict foreground maintenance latency or savings on a real build trace.

### Tracked retention v3

Run on Linux from the repository root. Use a fresh temporary directory per policy, supplied by the model.

    cargo test --locked --manifest-path native/service/Cargo.toml --test admission
    cargo test --locked --manifest-path native/service/Cargo.toml --lib admission_fault
    cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
      --example retention_bench --example retention-model
    native/service/target/release/examples/retention-model \
      native/service/target/release/examples/retention_bench tracked

Replay the v2 trace and layout with [bounded replacement](decisions/0005-offline-eviction.md#bounded-replacement). Keep ownership live across requests and protect direct action dependencies. Inspect up to four candidates per pressured miss, returning rejected entries to the back with the visited bit cleared. A bypass leaves the requested blob uncached. A fragmented rejection counts a failed initial placement when aggregate free bytes suffice, even if replacement then succeeds. The independent model recomputes block reachability from survivors, models one gap cursor and compares every phase counter and the final resident IDs. The Rust runner checks the reopened store and its actions.

ARM64 Linux release replay on tmpfs, 86 requests per policy.

| Policy | Hits | Candidates | Tail removals | Gap removals | Bypasses | New chunk MiB | Invalidations |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| FIFO | 35 | 121 | 2 | 19 | 21 | 11.25 | 0 |
| Second chance | 35 | 109 | 1 | 23 | 18 | 12.75 | 0 |

Both saw 20 fragmented rejections and 0.75 MiB peak holes. Second chance admitted three more objects during the changed phase without gaining hits. Lower placement bytes than v2 reflect skipped admissions as well as retention. This experiment cannot isolate the effect of action protection from the candidate and space limits. It measures neither writer latency nor device writes.

The tests exercise the fourth and fifth candidate boundary, repeats, last-owner loss, metadata quotas and the 64-chunk limit. Interrupt index publication before and after sync following both kinds of removal. Verify the pinned prefix, surviving payload, recovered accounting and another replacement after reopening.

### Joined retention v4

Repeat the release build from [v3](#tracked-retention-v3). Change only the interior placement rule to [join adjacent free blocks](decisions/0005-offline-eviction.md#joining-adjacent-free-blocks).

    cargo test --locked --manifest-path native/service/Cargo.toml --test coalesced
    cargo test --locked --manifest-path native/service/Cargo.toml --lib interrupted_join
    cargo test --locked --manifest-path native/service/Cargo.toml --lib cursor_and_exclusive_runs
    native/service/target/release/examples/retention-model \
      native/service/target/release/examples/retention_bench joined

The independent model marks eligible blocks after simulated removal. It selects the longest contiguous sequence and compares phase counters and final resident IDs with the Rust replay over the same 86 requests. The separate six-block bitmap test checks exact interval boundaries. ARM64 Linux release replay on tmpfs produced these results.

| Policy | Hits | Candidates | Tail removals | Gap removals | Bypasses | New chunk MiB | Invalidations |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| FIFO | 46 | 66 | 3 | 22 | 6 | 13 | 0 |
| Second chance | 46 | 63 | 1 | 21 | 8 | 12 | 0 |

Both gained eleven hits, all in the changed phase. Peak holes fell from 0.75 to 0.25 MiB and fragmented rejections fell from 20 to zero. FIFO placed 1.75 MiB more than its v3 control while second chance placed 0.75 MiB less. A single changed placement can alter later queue order. These gains depend on the particular layout and trace.

Check both orientations, a central remembered interval, a shared intervening chunk, one-byte overflow and reuse of a remaining block. Compare all cursor positions against a six-block bitmap. Inject failures on each side of the two removal syncs and the refill publication sync. Reopen, check segment order and complete the replacement while preserving the pinned neighbor.

### Volatile retention v5

Run the Linux tests and build the release benchmark as in [v3](#tracked-retention-v3).

    cargo test --locked --manifest-path native/service/Cargo.toml --test retention
    cargo test --locked --manifest-path native/service/Cargo.toml --lib failed_clock_refill
    cargo test --locked --manifest-path native/service/Cargo.toml --test store second_chance_marks
    native/service/target/release/examples/retention-model \
      native/service/target/release/examples/retention_bench volatile

The [library policy](decisions/0005-offline-eviction.md#volatile-victim-selection) owns victim selection and popularity. The benchmark mirrors membership for its byte accounting and checks each admission against the eight-inspection and four-candidate limits. The separate model chooses the oldest timestamp and charges every inspection, including hot rotations.

On ARM64 Linux tmpfs the 86-request release replay matched every v4 phase counter and final resident ID. FIFO made 66 attempts with no rotations and placed 13 MiB. Second chance made 63 attempts, rotated 14 times and placed 12 MiB. Both delivered 46 hits. This trace does not establish a hit-rate benefit for the scan cap. A separate fixture marks eight residents hot and observes a bypass after exactly eight rotations. Seven hot residents allow a cold selection on the eighth inspection.

The hot-read fixture compares the entire index and segment before and after 32 reads and checks thread write calls where procfs exposes them. Two synchronized readers check the hot object and latest arrival across 64 replacements in an eight-block store. Check the pinned action and absent victim after each replacement, then reopen and audit. Separate tests exercise concurrent marks, duplicate admissions, protected candidates, digest order after restart and an interrupted refill. The synchronized test checks visibility and retention. It does not measure reader progress during continuous writes.

### Owner retention

Run the owner contract on Linux. Cargo builds the real service for the selected profile. The fixture creates fresh temporary stores and starts loopback processes with explicit limits.

    cargo test --locked --release --manifest-path native/service/Cargo.toml --test retention_contract
    cargo test --locked --manifest-path native/service/Cargo.toml --test retention_batch
    cargo test --locked --manifest-path native/service/Cargo.toml --bin forge-service

With two 4 KiB blocks, read the first before uploading a third. The default must reject both write paths. FIFO must discard the first block. Second chance must keep it when the read and write use opposite APIs. Check present and missing digests, exact bytes and membership after restart. Repeat across two frontends using one owner.

Mix a bad digest, an initially rejected upload, a later duplicate and another refusal. Check each status and verify that the duplicate survived. Exercise a protected file and log, including action replacement and restart. In a disposable one-block store substitute different payload bytes and trigger replacement. Require a failed call and owner exit. Restore the original bytes and confirm the old index on reopen.

Three consecutive ARM64 Linux release runs on tmpfs passed these checks, including two independent frontends and controlled shutdown after a failed victim read. The previous owner returned RESOURCE_EXHAUSTED on the first FIFO replacement.

The Rust tests check protected skips at the inspection limit, cancellation of queued callers, successful sibling protection, paused ByteStream responses, and the restart signal on both write paths. [Owner retention](decisions/0005-offline-eviction.md#opt-in-owner-retention) remains disabled by default. Local recovery and small fixtures leave power loss, sustained churn latency and actual volume exhaustion open.

### Service churn v1

Build the release service and Rust driver on Linux with cached dependencies.
Put `TMPDIR` on the test filesystem and retain complete paired trials as JSONL.
The same executable checks captured rows on stdin and writes summary rows to
stdout. Use one driver for all arms and record its revision with the logs.
The service-load tables below retain the original Node client measurements.

    cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
      --bin forge-service --example retention-replay

    native/service/target/release/examples/retention-replay churn native/service/target/release/forge-service 6 > churn.jsonl
    native/service/target/release/examples/retention-replay churn-check < churn.jsonl

Each trial starts fresh owners for one and four closed-loop readers. Compare FIFO then second chance with one reader and reverse that order with four. Reverse both pairs on even trials. Use one client channel and one sequential writer. All blobs share a 256 KiB prefix and have a distinct 256 KiB suffix. Start with eight residents, pin the first through one action, then replace 64 objects with 64 singleton batch calls. Readers continuously check the pinned blob. Warm each reader before timing. Include client overhead and byte checks. Exclude reads that finish after the writer, but verify their payloads too.

The validator checks the [replacement counters](decisions/0005-offline-eviction.md#measuring-replacement-under-load) independently. The seven unpinned slots cycle in order, giving nine tail removals and 55 gap removals. The pinned object reaches the queue front ten times. Expect 74 inspections, including any rotations. Check every final resident, action and miss before and after reopening. Recompute nearest-rank percentiles from bounded samples and exclude both members of a pair from timing comparisons if any reader made no progress between the first and last completed write.

Six trials on four ARM64 Linux virtual CPUs, 4 GiB RAM, tmpfs, Rust release build and Node 24.24.0. All 24 runs passed with no excluded pairs and no capacity refusals. Each reader completed 63–65 requests between the first and last write. Median per-run rates, read percentiles in milliseconds and owner high-water RSS in KiB follow.

| Readers | Policy | Reads/s | Writes/s | Read p50 | Read p95 | Read p99 | Peak RSS |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | FIFO | 79.7 | 79.7 | 12.50 | — | — | 6,866 |
| 1 | Second chance | 79.8 | 79.8 | 12.50 | — | — | 6,870 |
| 4 | FIFO | 283.9 | 71.0 | 13.82 | 16.95 | 18.02 | 8,774 |
| 4 | Second chance | 285.3 | 71.3 | 13.83 | 16.51 | 18.36 | 8,822 |

The four-reader p99 ranged from 17.35 to 19.32 ms for FIFO and 17.47 to 24.17 ms for second chance. Each writer and each one-reader run recorded only 64 samples, below the 100-sample reporting threshold for tails. The small differences in throughput do not establish a policy advantage. The pinned object never leaves, so this measures progress under churn and excludes hit-rate changes. The client waits for a gRPC response between writes, unlike the continuous library writer. This setup leaves lock fairness under pipelined uploads, sustained memory pressure and NVMe behavior open.

### Concurrent retention pressure v1

Use the `retention-replay` build from [service churn](#service-churn-v1) on
Linux. For the recorded comparison, A was built from 83f4313 and B included the
queue change. Run two trials per invocation in A B B A A B B A order, using the
same driver against both release binaries.

    native/service/target/release/examples/retention-replay pressure native/service/target/release/forge-service 2 > trial.jsonl
    native/service/target/release/examples/retention-replay pressure-check < trial.jsonl

One channel sends 32 waves of four concurrent singleton BatchUpdateBlobs RPCs to a FIFO owner. Each 512 KiB blob shares a 256 KiB prefix and adds a private block. Seed eight blobs and pin the first with an 81-byte action. Alternate a full nine-block store and a 137-block append control, each with extra space for the action. Time only the waves, including client serialization and reply checks. Save all 128 outcomes and durations per trial. Check counters, exact bytes, misses, the pinned action and FIFO survivors by wave before reopening. Repeat the content checks after reopening and require identical survivors.

Linux ARM64, four vCPUs, 4 GiB, tmpfs, musl release. Medians over eight trials per cell. Latencies are nearest-rank percentiles per trial across all replies, including refusals.

| Mode | Build | Accepted in every trial | Successful writes/s | Wave sequence ms | p95 ms | p99 ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Full | A | 64/128 | 68.2 | 938 | 31.11 | 31.52 |
| Full | B | 128/128 | 85.1 | 1,504 | 48.00 | 49.50 |
| Append | A | 128/128 | 381.3 | 336 | 12.45 | 13.13 |
| Append | B | 128/128 | 382.6 | 335 | 12.15 | 13.02 |

Under pressure, successful throughput rose about 25% while processing the fixed request count took 60% longer. Trial p99 ranged from 31.23 to 33.79 ms before and 48.43 to 52.71 ms after. The baseline completed half the requests with refusals. These are different mixes of work. Scheduling can change how many calls share the first flush. The append rates overlap. Short loopback runs cannot predict sustained tails, durable disk costs or other capacity limits.

#### Three-build comparison

A second experiment adds C, the [singleton optimization](decisions/0005-offline-eviction.md#reusing-a-singleton-refusal). Use A as above, B from 11cbc5b and C from bc636be. A subsequent scheduling fix accounts for a refused sibling when a retry fills an existing gap. This fixture starts without gaps and uses singletons. The recorded run used the Node client and checker from C for all three builds. For a fresh Rust comparison, use the same Rust executable for all runs. With the three release binaries in the current directory named A, B and C, start with a new results directory.

    mkdir results
    for build in A B C C B A B C A A C B C A B B A C; do
        native/service/target/release/examples/retention-replay pressure "./$build" 2 >> "results/$build.jsonl" || exit 1
    done
    for build in A B C; do
        native/service/target/release/examples/retention-replay pressure-check < "results/$build.jsonl" || exit 1
    done

The checker reconstructs wave membership, tail placements and inspections, validates the samples and reports ranges and medians for each build. It flags fewer than five pairs and fewer than 100 successful samples per run. Files must contain complete runs, up to 64 pairs and 1 MiB per build. As above, use all replies for these percentiles. A has too few successes per pressure run to compare successful-only tails.

| Mode | Build | Accepted in every trial | Successful writes/s | Wave sequence ms | p95 ms | p99 ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Full | A | 64/128 | 68.0 | 942 | 31.35 | 31.79 |
| Full | B | 128/128 | 84.9 | 1,508 | 48.04 | 49.50 |
| Full | C | 128/128 | 106.2 | 1,205 | 38.56 | 39.81 |
| Append | A | 128/128 | 380.3 | 337 | 12.42 | 12.78 |
| Append | B | 128/128 | 379.1 | 338 | 12.49 | 12.83 |
| Append | C | 128/128 | 380.1 | 337 | 12.40 | 12.94 |

Twelve trials per cell on the same VM. At capacity C completed 25% more successful writes per second than B with identical admissions and inspection counts. Its p99 ranged from 39.35 to 49.79 ms. Relative to A, C delivered 56% more successful writes per second but took 28% longer to answer all requests. The original grouping tradeoff remains visible. Append median throughput differed by less than 1% across builds.

### Mixed load v1

Use the same Linux release driver and service as in [concurrent pressure](#concurrent-retention-pressure-v1). Repeat the full FIFO case in alternating order with zero and four readers on the writer channel. Each reader first verifies one pinned read, then loops on that same 512 KiB blob. Count only reads completed inside the 128-request writer interval. Verify any outstanding response before auditing the store. Take [upload counter](decisions/0004-rust-reapi.md#upload-queue-timing) deltas around the workload to exclude seeding. Linux VmHWM includes process startup and warmup through the workload, before the final audit.

    native/service/target/release/examples/retention-replay mixed native/service/target/release/forge-service 6 > mixed.jsonl
    native/service/target/release/examples/retention-replay mixed-check < mixed.jsonl

The checker validates writer outcomes, survivor waves, FIFO costs, flush counts, clock bounds and paired order. It reports excluded pairs if a reader never completed a read between writer replies 1 and 128. Inspect those trials for stalls before interpreting rates. It flags fewer than five pairs or fewer than 100 latency samples and reports missing RSS. Limit each lane to 4,096 recorded reads and input to 12 pairs of 320 KiB per row.

Six paired trials on Linux ARM64, four vCPUs, 4 GiB, tmpfs, musl release. Ten trials admitted 128 uploads in 128 flushes. Four-reader trials 2 and 5 admitted 125 each in 125 flushes and refused three uploads in the first wave. All four initial calls can queue behind readers before the owner has observed pressure. Write p99 includes refusals. Every reader completed 31 reads between the first and last writer replies. No pair was excluded. Values below are medians of per-run results. Wait includes direct calls at zero.

| Readers | Writes/s | Write p99 ms | Reads/s | Read p99 ms | Wait ms/call | Service ms/flush | Service share | Peak KiB |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 105.9 | 40.05 | — | — | 13.40 | 8.98 | 95.4% | 8,562 |
| 4 | 102.2 | 41.66 | 102.6 | 42.42 | 13.73 | 9.07 | 92.8% | 10,586 |

With readers, trial write p99 ranged from 40.06 to 42.16 ms and read p99 from 42.14 to 42.93 ms. Service share sums serialized admission time over the client interval. It excludes other lock users and overlapping waits. The client waits for each wave, and a single action keeps the read key resident. This short run leaves sustained fairness, varied key distributions, actual disk synchronization cost and the effect of monitoring itself unresolved.

### First-wave admission

The original [mixed workload](#mixed-load-v1) exposed a race in scheduling. Run the Linux service tests filtered to `first_full_wave` and `tests::budget` to reproduce the controlled case. The queue test holds a reader until four callers are pending on a full store with a pinned action. The old scheduler returned StorageFull. The new test requires four successful flushes, exactly five candidate inspections and the expected eight survivors. Budget tests cover action growth, shrink, duplicate updates, capacity refusals, corruption, ambiguous sync failures, reopen and the difference between an interior hole and append space.

Compare release binaries A from b83d100 and B with the [current append allowance](decisions/0005-offline-eviction.md#concurrent-upload-pressure). Use a matching Linux VM and the same client for both builds. In A B B A order, run the commands below once per invocation, substituting the selected service binary for `./A` and saving each pair of files separately.

    native/service/target/release/examples/retention-replay mixed ./A 4 > mixed.jsonl
    native/service/target/release/examples/retention-replay mixed-check < mixed.jsonl
    native/service/target/release/examples/retention-replay pressure ./A 2 > control.jsonl
    native/service/target/release/examples/retention-replay pressure-check < control.jsonl

All pairs passed the checkers. Across eight four-reader trials per build, A accepted 125, 126, 127, 125, 128, 128, 125 and 128 of 128 requests. All 12 refusals were in the first wave. B accepted all 1,024 requests. Readers completed 31–32 reads per lane between writer replies on A and 31 each on B. The zero-reader runs accepted every request. Medians across individual trials follow, including all replies in each p99.

| Readers | Build | Successful writes/s | Write p99 ms | Reads/s |
| ---: | --- | ---: | ---: | ---: |
| 0 | A | 106.4 | 39.74 | — |
| 0 | B | 106.8 | 40.01 | — |
| 4 | A | 101.6 | 41.41 | 102.5 |
| 4 | B | 102.2 | 41.19 | 102.2 |

Four append controls per build gave median rates of 382.1 and 378.9 writes/s, with ranges of 378.9–390.8 and 366.6–383.2. Four controls are insufficient for a throughput conclusion. The full-store controls without readers or queue scrapes between seed and upload admitted all requests. This workload exercises distinct missing blobs. A near-full store receiving duplicates or heavily shared uploads can lose grouping opportunities and needs separate measurement.

### Sharded mirrors

From the repository root on Linux with the locked dependencies cached, run the static cluster contract. Cargo builds the service and the test uses private disposable directories and loopback owner processes.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml --test cluster_contract
```

The two-shard wire test checks response order, duplicate and invalid items, cross-shard actions, exact placement on all six owners, and full and ranged ByteStream reads, including a range that ends at EOF. During an outage it requires verified reads, refusal of full-replica checks and writes, and preservation of the previous action result after a failed update. After the missing owner returns, a partial write stays readable and `FindMissingBlobs` lists it until an immutable retry succeeds. The test restarts owners on their original ports and corrupts stopped disposable replicas one at a time. It requires fallback while a healthy copy remains, refusal to repair corrupt copies, and zero data frames when every copy is damaged. [Assertion map](../native/service/tests/cluster_contract/README.md)

For the separate Bazel replay, set `BAZEL` to the installed standalone
Bazel 7.6.1 binary on Linux. The replay uses separate output bases for
cold, warm, output group and edited-input builds.

```sh
cargo build --offline --locked --manifest-path native/service/Cargo.toml \
  --bin forge-service --example bazel-evidence
native/service/target/debug/examples/bazel-evidence run \
  native/service/target/debug/forge-service "$BAZEL" --cluster
```

For manual recovery of a known missing immutable blob on the [static layout](decisions/0007-sharded-mirrors.md), keep all owners running and use the existing action directory, exact lowercase SHA-256 and decimal size.

    forge-service repair "$ACTION_DIR" "$HASH" "$SIZE"

The count reports verified repairs. A second run on three healthy copies prints `repaired=0`. The tool checks the placement file independently. Investigate a mismatched layout, unavailable peer or corrupt payload before repeating. Never remove the placement file to force a new layout.

### Replacing a mirror

Run the [Bazel mirror replacement replay](BAZEL_REBUILD.md) for a client
check during recovery. It includes a warm build with the replacement as
the only available owner of the affected shard.

For bounded shared-large candidate writes, use the
[rebuild write checks](REBUILD_WRITES.md). They cover request limits,
verified survivor data, exact batch acknowledgements and candidate readback.
They do not measure whole-device cost.

The static cluster contract checks first boot with a missing owner, duplicate identities, re-enrollment refusal, live locks, wrong sources and rejection of both an unrecognized volume and the retired volume at the original port. The replacement must recover distinct partial writes from both survivors. Other Rust tests cover identity commit faults, membership sync failures on either side of rename, corrupt input, pagination and insufficient destination capacity. [Run the static cluster tests](#sharded-mirrors)

Run the live [replacement preflight](MAINTENANCE_COMMANDS.md#live-replacement-preflight)
fixture on Linux with locked dependencies cached.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --test owner_capacity replacement_preflight
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --test owner_capacity live_union_estimate_matches_stopped_growth_and_historical_paging
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --bin forge-service replacement_refuses_a_missing_owner_that_returns_during_observation
```

The outage fixture checks exact union counts and byte totals, then inserts
objects on both sides of a saved cursor. It refuses continuation during loss of
a survivor and against a same-port substitute, then resumes at the same cursor
after strict reopen of the pinned survivor. A fresh pass finds the insertion
behind the cursor. Direct reads on all three owners, the stored action and the
durable generation receipt check for unintended changes. The growth fixture
checks a genuinely stale generation-1 request after generation 2 is published.
The focused unit fixture starts a listener during sampling to exercise the
second missing-port probe.

Run the replacement intent and restart fixtures separately from the online
preflight. The storage tests inject failures before and after index sync and
require a whole receipt revision with repair tickets preserved. The authority
tests check publication from the exact prepared membership, reconstruct an
intent after the envelope and before the index commit, and refuse missing,
torn or mismatched predecessor envelopes. Envelope tests cut file and
directory sync and prove that an exact retry repeats both barriers. The idle
edge fixture compares an intent-only control with the real envelope before
and after the index commit using a reserved loopback owner port.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --lib store::placement::replacement
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --bin forge-service frontend::cluster::replacement
```

For a fresh cluster, start all owners before the router. To upgrade a known port-only cluster, stop the router and upgrade all owners together. Inspect each store and confirm the original port assignments. With every owner running, execute the following once from the repository root.

    service=native/service/target/release/forge-service
    "$service" enroll "$ACTION_DIR"

Enrollment trusts the current listeners. Never use it to replace lost or damaged membership. Preserve the entire action directory including placement.v1 and members.v1. Keep members.pending reserved for staging.

To replace the first member of the second triple in the README example, stop the router, repairs and all three members of that triple. Use the original survivor directories and a new empty private directory on a durable volume. Preserve the configured store limits and keep the retired directory offline.

    service=native/service/target/release/forge-service
    mkdir -m 700 "$NEW_DIR"
    "$service" rebuild "$ACTION_DIR" 9201 "$DIR_9202" "$DIR_9203" "$NEW_DIR"

After success start the new directory on 9201 and restart the survivors and router on their original ports. Confirm a complete write and FindMissingBlobs on the affected shard and read known outputs directly from the new owner. A failed rebuild can leave a partial destination. Preserve it and both source stores, especially after an uncertain directory sync. On restart the router accepts only the selected identity. Check a three-member presence query against the recovered configuration before resuming traffic. Do not edit the map or reuse a partially built directory for another attempt.

### Live same-port mirror replacement

Use a replacement-capable Linux checkout with the locked dependencies
cached. The fixtures exercise one loopback `cluster` authority with
`FORGE_MIRROR_ACKS=2` and externally managed standard owners with
`FORGE_PREFILL_SOURCE=1` for pinned inventory. The supported client paths
are the authority and ordinary forwarding frontends. Keep RAM and edge
repair disabled and leave cluster spooling unset. Direct-routing edges,
quorum, large and chunk-mapping owners, retention and concurrent placement
or offline maintenance are outside this profile. [Operator runbook](REPLACE_LIVE.md)

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --test owner_capacity replacement::
CARGO_BUILD_JOBS=1 cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --test prepare_member --test replace_concurrent --test replacement_traffic --test replace_live_abort
```

- `prepare_member` verifies offline identity creation and retry, strict owner
  startup on that volume and refusal of an action store even if its external
  layout files are missing.
- `owner_capacity` walks the two pinned survivor inventories with a mutable
  cursor and checks the observed union and disagreements. It refuses a stale
  generation, an occupied retired port, a missing survivor and a wrong-pin
  substitute. The placement and membership files remain byte-identical.
  The observations describe indexed rows in each page.
- `replacement_traffic` checks the mask across strict reopen with the
  retired owner still answering. Batch and ByteStream writes need both
  survivors and exact repair debt. Losing one survivor refuses new writes
  and completed upload status while verified reads remain available.
- `replace_concurrent` holds a candidate copy while `BatchUpdateBlobs`,
  ByteStream writes and action publication progress. The per-ticket checks
  expect `QueryWriteStatus` to report completion for each newly acknowledged
  write and `NotFound` for a seed without debt on the masked route. The test
  verifies that the successor worker retires the carried tickets, then reads
  back routed content and all three direct copies after strict reopen.
- `replace_live_abort` refuses restore with the candidate pin at the port,
  interrupts the authority after restore publishes and before its reply is
  received, then retries after strict reopen. It checks the exact predecessor
  receipt, refuses reuse of the abandoned candidate identity, and checks
  repair debt for acknowledged writes on the restored route.

Run the separate ignored drills explicitly.

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --test replace_live replace_live_preserves_acknowledged_cas_and_actions -- --ignored --exact
CARGO_BUILD_JOBS=1 cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --test replace_recovery --test replace_restore_reopen -- --ignored --test-threads=1
CARGO_BUILD_JOBS=1 cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --test replace_tree nested_tree_requires_candidate_leaf_and_survives_same_port_replacement \
  -- --ignored --exact
```

The restore drill commits a replacement, interrupts another and checks
that restore returns to the last committed volume and retires outstanding
repairs. These drills check generation advance with unchanged ports and layout,
exact retry and stale-attempt refusal, and cold readback after publication.
The process-loss cases cover a partially copied candidate, repeated quota
refusal, a prepared successor that never renamed, and strict recovery of
the published successor. The Tree fixture holds a nested leaf back from a
candidate that already has the descriptor. It requires `FailedPrecondition`
for the update and exact survival of the previous action, then checks all
three copies and both acknowledged results after publication. The authority
reopens and reads those stored Tree actions with new directory publication
disabled. [Directory output profile](DIRECTORY_OUTPUTS.md)

The fixtures use disposable stores on one physical host. They exercise
process loss and control reply loss. Independent failure domains,
power-loss durability and sustained foreground and repair costs require
separate qualification. [Production recovery gates](PRODUCTION.md#live-mirror-replacement-rollout)

### Live capacity expansion

On Linux run the focused recovery and wire tests from the repository root.

```sh
cargo test --locked --manifest-path native/service/Cargo.toml --lib --bin forge-service \
  --test live_growth --test live_quorum --test strict_reopen --test membership_rollback \
  --test authority_volume_recovery --test growth_dependencies \
  --test router_recovery --test frontend_ram_coalescing
```

[Live edge fixtures](decisions/0016-live-edges.md) use real owner processes.
They check two appends over an existing connection, an idle edge's concurrent
first reads after authority loss, cancellation and a replacement edge during
copy, a re-bound authority port, replaced directories, mixed policies and
offline owner replacement with an upload in flight. The two-copy live
edge test checks acknowledgements with one owner down, refusal with
two down, and exact recovery on all owners after repair. The lease tests drive 24 concurrent readers
past a waiting publisher. The [RAM restart tests](RAM_RESTART.md) check
per-frontend read counts, cancellation and recovery across real restarts.

[Operator steps](LIVE_GROWTH.md) and the [protocol decision](decisions/0015-live-growth.md)
describe a live append with three required acknowledgements. The test
gates real owner writes and confirms foreground progress before releasing
the copy. It exercises a held old-only upload, a lost destination, CLI
cancellation, an authority kill, retry, action publication while copying
and a low digest inserted after the scan passed it. A separate test keeps
a single connection to a bounded RAM frontend across two appends, checks
cache hits, queries fresh edges, reopens all nine owners, and reads the
known bytes independently of frontend RAM. Store tests inject faults on
both sides of the prepare, finalization and interrupted-prepare cleanup
syncs.

The two-acknowledgement test holds a copy, stops one new owner and
requires a foreground batch containing both moving and stationary keys
to succeed on the old map before the hold expires. It checks all three
reopened stores directly and retries the append without restarting the
router. A second test stops an owner after publication and checks repair
on the newly selected triple with the same router, then repeats with a
router kill and an on-disk check of the debt before recovery. A unit test
rejects stale retirement against a newer receipt. The handoff test
creates missing-copy debt before growth, checks that it survives an
aborted append, then requires exact bytes on every new owner before
the final ledger is empty.

The parallel upload fixtures mix a stalled or overloaded destination with
a wrong member or bad size. They require the hard error and zero writes
on the original map. Another pair delays the source lookup beyond the
write midpoint and checks both placements before the overall deadline.
This evidence covers trusted loopback and process loss only.

For persistent-volume replay, follow the [seven-guest append and cold per-owner audit](GUEST_EXPANSION.md). Preserve the recorded pre-publication progress predicate and verify both the retained copies on the original group and the expected final placement. Use the [scale sweep](GUEST_SCALE.md) for matched fixed-placement trials and the client calibration and phase accounting commands. These checks exercise virtual disks on one physical host.

Use the [paired growth runner](GROWTH_TRIALS.md) with a fresh volume set for each trial. Exercise its cold placement oracle and launcher failure paths from the repository root.

    cargo test --locked --offline --manifest-path native/service/Cargo.toml --example growth-trials
    sh test/guest/growth-trials/test-run-pairs.sh

The live growth process tests kill the authority with an overlapping destination copy and new two-copy debt. The router recovery tests overlap an authority outage with owner loss and check live edges and independent cached reads. Keep those process checks separate from timing trials.

### Weighted growth

The nine-owner case in `cluster_contract` checks independent vectors for weights 1, 1, 2. Two old groups each release 16,384 of their 32,768 partitions. The fixture requires a report of 14 scanned source rows and four distinct moved objects totaling 19 logical bytes per new replica. Two objects exist on only one source apiece. It verifies placement directly on all nine endpoints across two router starts. It replaces a member from an original group and a member from the new group, then rechecks the action results. The closed-output cases verify the committed generation when growth or replacement cannot write its report. [Run the static cluster tests](#sharded-mirrors) [Closed-output checks](MAINTENANCE_FENCES.md#closed-report-output-after-publication)

From native/service, run the deterministic movement comparison with the same Rust toolchain used for verification.

    cargo test --locked synthetic_growth_v1 -- --nocapture

Growth v1 generates 1,048,576 pairs of SplitMix64 values for uniform digest prefixes and independent sizes (90% 4 KiB, 9% 128 KiB and 1% 4 MiB). For two to three equal groups, the table reassigns 349,196 objects and 20,262,371,328 of 60,311,953,408 logical bytes. Recomputing first-byte modulo three reassigns 696,367 objects and 40,081,428,480 bytes. This measures assignments only. It excludes replication, deduplication, physical I/O, elapsed migration time and request latency. Test real skew before sizing disks.

For an existing two-group deployment, preview a third group of weight two. The preview reads placement only and reports partition counts. Run it with the router up or stopped.

    service=native/service/target/release/forge-service
    "$service" plan-growth "$ACTION_DIR" 2

Stop all processes using this cluster. Set each DIR variable to the actual private directory for the corresponding port. Use the same quota environment throughout. Reserve three new ports distinct from every existing port including the router. Create fresh directories on durable filesystems.

    mkdir -m 700 "$DIR_9301" "$DIR_9302" "$DIR_9303"
    "$service" grow "$ACTION_DIR" 2 9301,9302,9303 \
      "$DIR_9101" "$DIR_9102" "$DIR_9103" "$DIR_9201" "$DIR_9202" "$DIR_9203" \
      "$DIR_9301" "$DIR_9302" "$DIR_9303"

After success start all nine owners on their assigned ports. Restart the router with the expanded list.

    "$service" cluster "$ACTION_DIR" 9092 9101,9102,9103 9201,9202,9203 9301,9302,9303

Check writes, presence and restored actions before resuming traffic. In case of failure keep all directories and inspect the committed generation, ports, weights and bucket counts with `"$service" inspect-cluster "$ACTION_DIR"`. The router rejects any port sequence inconsistent with the recovered membership. Never modify membership manually or reuse a nonempty destination. A pre-publication retry needs fresh directories. Preserve original data until the [migration limits](decisions/0008-weighted-growth.md) are understood.

### Live prefill

Use the same initial layout and new directories as [weighted growth](#weighted-growth). Start each existing standard owner with FORGE_PREFILL_SOURCE=1 before prefill. Enabling the option requires restarting those processes. Leave the router running. Keep the new directories private, initially empty and offline. Run one maintenance process at a time with the intended destination quotas.

    service=native/service/target/release/forge-service
    FORGE_PREFILL_MIB_PER_SECOND=64 "$service" prefill "$ACTION_DIR" 2 9301,9302,9303 4096 \
      "$DIR_9301" "$DIR_9302" "$DIR_9303"

Repeat with the same directories in order until budget_exhausted=false. The object budget accepts 1 through 65536. The optional rate accepts 1 through 4096 MiB/s and defaults to 64. A completed pass only means the cursors reached the end. Recent insertions may still need copying. Retry busy owners after the competing operation ends. If membership changes, use fresh destinations.

During a rolling restart, optionally set `FORGE_PREFILL_DEFER=1` on the prefill command only. The default fails on the first error. The opt-in mode can leave one source per group for a later pass when that source is unavailable or times out. Read `deferred_sources` on every invocation, including the ones that exhaust their budgets. The allowance and count reset on each invocation. Track any deferred group and member from stderr. A pass with deferrals can miss keys present only on those members. After recovery, complete the cursor cycle and run a fresh strict sweep from the beginning. A successful prefill never authorizes changing placement.

Stop the router and all owners, then reconcile the staged triple using the existing source directories in placement order.

    "$service" finish-growth "$ACTION_DIR" 2 9301,9302,9303 \
      "$DIR_9101" "$DIR_9102" "$DIR_9103" "$DIR_9201" "$DIR_9202" "$DIR_9203" \
      "$DIR_9301" "$DIR_9302" "$DIR_9303"

Check the committed generation and restart as for weighted growth. The caught_up counter counts distinct moving digests that needed at least one target write during reconciliation. After uncertain publication, inspect the generation and ports before retrying. Keep all directories intact. Never reuse a prefilled triple for another generation. Disable source enumeration on ordinary restarts.

The static cluster contract copies one object, resumes for three and finds zero more on the next pass. It launches reads and an action lookup alongside each invocation. These calls can finish during process startup, so measure elapsed downtime and sustained contention separately. The original cluster then accepts a five-byte write. Offline reconciliation reports `caught_up=1` and verifies all five moving objects totaling 24 logical bytes per new replica. The suite also checks disabled source inventory, mismatched weights, reversed stage order, a wrong source and live source locks. [Run the static cluster tests](#sharded-mirrors)

### Chunk placement and capacity

Use the [independent oracle](PLACEMENT_ORACLE.md) and [reopened stores](PHYSICAL_REUSE.md) to check placement accounting. Compare [generated inputs](CDC_CORPUS.md), [compiler artifacts](BUILD_REUSE.md), [framing](STREAMING_CDC.md), [placement skew](AFFINITY.md), [indexed space](INDEX_COST.md) and [reclaimable payload](RECLAIM_ECONOMICS.md) separately.

### Growth under failure

Run the following Linux tests against disposable local stores. The wire fixtures use loopback only.

    cargo test --locked --offline --manifest-path native/service/Cargo.toml --test growth_outage --test prefill_policy --test repeated_growth --test outage_scrub --test membership_rollback
    cargo test --locked --offline --manifest-path native/service/Cargo.toml --bin forge-service frontend::cluster
    cargo test --locked --offline --manifest-path native/Cargo.toml --no-default-features --example cutover_oracle

Use the [planning report](GROWTH_PLANNING.md) before starting a transfer. Check [source failures](GROWTH_OUTAGE.md), [per-invocation limits](PREFILL_POLICY.md), [repeated appends](REPEATED_GROWTH.md), [membership restoration](MEMBERSHIP_RECOVERY.md) and [interrupted repair](OUTAGE_SCRUB.md). Measure [foreground work](GROWTH_LOAD.md) separately from [local capacity](GROWTH_SPACE.md). The [cutover model](CUTOVER_INVARIANTS.md) describes a future transition protocol. This offline workflow needs stopped processes for the final switch. The [live authority](LIVE_GROWTH.md) and [shared catalog](QUORUM_GROWTH.md) have separate online procedures.

### Rolling owner restarts

The static cluster contract distinguishes bytes on two surviving owners from a completed upload with durable repair debt. It checks degraded CAS and ByteStream writes, action publication, status and presence, refusal after a second outage, and verified reads from the single survivor. It kills the router before the missing member rejoins and verifies all acknowledged bytes directly on that owner before issuing another routed request. The rotation test checks two complete cycles of owner selections for both unary and stream reads, with exactly one owner serving each healthy request. The broader repair tests cover 65,536 repair entries, atomic overflow refusal, deduplication, checksums, failed sync and reopen. [Run the static cluster tests](#sharded-mirrors) [Two-ack recovery](decisions/0009-rolling-restarts.md)

Run the separate replays from the repository root on Linux with cached
Cargo dependencies. For the Bazel replay, set `BAZEL` to the installed
standalone Bazel 7.6.1 binary and restrict the test environment to loopback.

    cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
      --bin forge-service --example rolling-replay --example replica-reads --example bazel-evidence
    service=native/service/target/release/forge-service
    native/service/target/release/examples/rolling-replay rolling "$service" "$service"
    native/service/target/release/examples/replica-reads mirror "$service" > mirror.jsonl
    native/service/target/release/examples/bazel-evidence run "$service" "$BAZEL" --rolling-restart

The two service paths select the strict and two-ack binaries in that order. For strict mode alone, run `native/service/target/release/examples/rolling-replay rolling --strict-only "$service"`. The Rust tonic client emits `forge-rolling-load-v1` rows with `driver: "rust"` and `node: null`. Use matching drivers when comparing timing samples.

The Bazel replay checks clean builds during a simultaneous outage of one owner in each of two groups, edits spanning both groups, warm reuse and restart. The separate Rust [staggered restart](STAGGER.md) workload covers overlapping outages in four groups. [Read fallback](READ_FALLBACK.md#reproduce) covers a connected owner that stops responding.

Rolling load v1 runs each policy with three successive owner stops. Each phase issues 40 waves with a hot read, a distinct 4096-byte write and an action lookup. The driver rechecks every acknowledged payload on every owner before exiting. With only 40 samples the per-phase p99 is a maximum.

In three historical paired Node release runs on a four-vCPU ARM64 Linux VM with tmpfs, each policy served all 360 outage reads and all 360 action lookups. Strict mode accepted 0/360 fresh writes during outages and 350/360 during the returning phases. Two-ack mode accepted 360/360 in each phase. The returning owners held the entire pre-restart ledger at observations 1581–1882 ms after starting recovery. Polling every 150 ms gives upper bounds. The runs used one host and a finite recovery window.

The Rust mirror driver emits one v1 JSON row with four cases. Inspect each
case's error counts and owner hit deltas. A report can include measured RPC
errors. [Paired mirror load](CLUSTER_LOAD.md#hot-mirror-read-comparison)

Mirror load v1 uses one 64 KiB digest, 24 warmups and 384 measured unary reads per case. The historical Node comparison used release builds at ddad381 and the rotation prototype on the same VM, three trials in baseline, candidate, candidate, baseline, baseline, candidate order. Each measured trial had zero errors. Healthy owner hit counts changed from 384/0/0 to 128/128/128. With the first owner offline the survivors changed from 384/0 to 192/192. The table shows medians across trials. Tail variance and slower cases preclude a general speedup claim.

| Owners | Clients | Baseline reads/s | Rotated reads/s | Baseline p95 ms | Rotated p95 ms | Baseline p99 ms | Rotated p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| All | 1 | 1804 | 1764 | 0.690 | 0.689 | 2.944 | 2.550 |
| All | 4 | 3632 | 3710 | 2.871 | 2.394 | 4.299 | 4.347 |
| Two | 1 | 1898 | 1941 | 0.574 | 0.613 | 3.139 | 2.823 |
| Two | 4 | 3818 | 3833 | 1.958 | 2.553 | 3.951 | 4.091 |

## Operator checks

Run from the repository root. The offline commands require both locked Cargo
caches for the Linux suite. For static checks on macOS, only the storage crate
cache is needed. On a machine with registry access, populate the cache before
running offline or preparing an offline guest.

```sh
cargo fetch --locked --manifest-path native/Cargo.toml
cargo fetch --locked --manifest-path native/service/Cargo.toml
```

```sh
export CARGO_BUILD_JOBS=1
cargo test --offline --locked --manifest-path native/Cargo.toml --no-default-features --example repo-checks
cargo run --offline --locked --manifest-path native/Cargo.toml --no-default-features --example repo-checks
```

`repo-checks` validates local Markdown targets and anchors, active maintenance
commands and fixture paths, and the native configuration inventory.
Pass `-- --root CHECKOUT` to Cargo to check a separate checkout.

The [disposable cache](DISPOSABLE_CACHE.md) CLI check requires the four
usage forms and accepts only rosters of 1, 2, 4 or 8 owners. Run it with:

```sh
cargo test --offline --locked --manifest-path native/Cargo.toml --no-default-features \
  --example repo-checks disposable_cli_checks_exact_usage_and_roster_arity
```

On Linux, build the default service executable and run the real fixtures. They
generate fixture data in the local temporary directory. Use IPv4 loopback, a
writable local filesystem with spare space, and `/bin/kill`. The operator
commands run their workers in private process groups. The verifier signals the
owned group on SIGINT, SIGTERM, deadline expiry, or worker exit and reaps the
direct worker. The group deadline is 180 seconds.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml --example forge-verify --test process_lifecycle --test volume_pressure
cargo build --offline --locked --manifest-path native/service/Cargo.toml --bin=forge-service --example forge-verify
service=native/service/target/debug/forge-service
verify=native/service/target/debug/examples/forge-verify
"$verify" context --check-only
"$verify" context
"$verify" native-cli "$service"
"$verify" native-config "$service"
"$verify" native-health "$service"
"$verify" native-space "$service"
"$verify" native-shutdown "$service"
"$verify" native-maintenance-fences "$service"
"$verify" native-inventory-pins "$service"
```

See the [maintenance CLI fixture](CLI.md#executable-contract-check),
[filesystem reserve](SPACE.md#verification), [shutdown check](#native-shutdown),
[maintenance fences](MAINTENANCE_FENCES.md), and [inventory pins](CAPACITY.md#inventory-pin-lifetime)
for exact assertions. The inventory pin fixture waits for the real 30-second lease.
The [build-context checks](BUILD_CONTEXT.md) cover the static Git allowlist
with `service-context` and reconstruct the tracked COPY inputs with
`forge-verify context` for an isolated service compile. Run
the [offline chart checks](../deploy/helm/forge-cache/README.md#offline-checks) separately.
Follow the [local service image check](IMAGE_SMOKE.md) for Docker behavior.

The previous Node health and capacity fixtures passed in an ARM64 Linux VM alongside 198 Rust tests. Run the [Rust owner capacity and growth estimate tests](OWNER_CAPACITY_TESTS.md) for current coverage. See [probe interpretation](HEALTH.md) and [accounting](CAPACITY.md).

## Reclaim and repair contracts

Run the Linux service integration targets from the repository root with locked
Rust dependencies cached.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --test reclaim_lifecycle --test repair_contracts
```

Use the debug profile for the durable reclaim checkpoint. The
[one-page](RECLAIM.md#verify-the-fixture) and [batch](RECLAIM_BATCH.md#verify-the-fixture)
fixtures check cursor scope, replica verification, capacity and lock refusals,
and exact copies after partial commits and report failures. The
[interrupted retry test](RECLAIM_RESUME.md) requires empty stdout after reaping
the killed command and verifies that both cursor retry paths preserve the same
inventory. The [repair status fixture](REPAIR_STATUS.md#verification)
covers command and restart behavior, [strict resumption](REPAIR_RESUMPTION.md) checks the durable
queue and all replica bytes, and [repair fairness](REPAIR_FAIRNESS.md) preserves the blocked and
control profiles with per-owner read accounting. The repair fixtures
reserve owner, router and inventory ports outside the Linux ephemeral
range before first launch. Strict restarts must report the same
configured endpoints without selecting a replacement port.

## After expansion

Run the [reclaim lifecycle checks](#reclaim-and-repair-contracts) for historical replica recovery.

On Linux, run one fresh expansion followed by one with prefill. Select the test filesystem with `TMPDIR`.

    cargo build --locked --release --manifest-path native/service/Cargo.toml --bin forge-service --example growth-replay
    native/service/target/release/examples/growth-replay load native/service/target/release/forge-service > growth.jsonl

The driver reports the prefill and stopped command durations from launch through exit and output capture. These intervals exclude owner and router shutdown, restart, readiness, and reclamation. Use the same release replay driver and mode for both revisions in a timing comparison.

Three historical ARM64 Linux tmpfs trials with the Node driver against the prefill implementation at `ddad381` moved 556 of 1,088 objects (15,978,496 of 31,158,272 logical bytes). Prefill copied 524 objects before reconciliation caught 32. Fresh growth took 348, 331 and 332 ms. Prefill took 821, 823 and 845 ms followed by stopped commands of 171, 170 and 172 ms. Fixed trial order and memory-backed storage limit interpretation.

## Frontend RAM verification

For the [shared router cache](ROUTER_RAM.md) run the following on Linux.

```sh
cargo test --locked --manifest-path native/service/Cargo.toml \
  --test router_ram --test router_ram_growth --test router_ram_validation \
  --test router_ram_backpressure --test quorum_router_ram --test router_ram_integrity \
  --test router_ram_join --test router_ram_settings --test wave_overlap \
  --example router-hot
```

Verify that both public read APIs reuse the same bytes across shards, that
live growth copies the actual replicas, and that missing receipts still gate
reads. The stalled-client test closes every parked response and requires a
replacement wave and graceful shutdown. The integrity fixture exercises
corrupt copies, cancellation and fallback. The scripted owners also return
conflicting completion statuses and an extra unary message. Neither can
count as a verified fill or advance second-hit admission. For throughput, run the [paired
trial](ROUTER_RAM.md#measurements) and report requests refused at capacity
separately from verified calls.

Run `cargo test --locked --manifest-path native/service/Cargo.toml --test ram_admission` on Linux. The Rust wire suite covers overlapping fills, missing trailers, zero-window response delivery after eviction and second-hit admission. The historical [RAM fixture](FRONTEND_RAM.md) observed 11 owner reads with caching off and 2 with 2 MiB enabled in an ARM64 VM. Unit tests also stall readers on four separate evicted allocations and verify that deadlines release memory and permits. [Wire test parity](RAM_ADMISSION_TESTS.md) records the assertion coverage.

## Live replica recovery

Run the [Linux replica recovery fixture](RECONCILE.md) from the repository root. It covers disjoint inventories, direct replica checks, partial page replay and conflicting or corrupt owners.

    cargo test --locked --manifest-path native/service/Cargo.toml --test reconcile_contract

## Stalled owner

Run `cargo test --locked --offline --manifest-path native/service/Cargo.toml --bin forge-service --test wave_missing --test slow_upload` on Linux. Check fast and slow failures, cooldown expiry, strict mode, refusal of a second outage and durable repair for a degraded upload. Repeat the [guest outage replay](GUEST_OUTAGE.md#paired-slow-connection-replay) for elapsed time and independent disk audits.

Run the [stall fixture](../native/service/tests/transport_stall.rs) on Linux. It pauses a connected owner, acknowledges a batch after its deadline and checks a second batch, ByteStream upload, action publication, presence and upload status within four seconds total. It then pauses a second owner, requires refusal and verifies automatic recovery after resumption.

    cargo test --locked --manifest-path native/service/Cargo.toml --test transport_stall -- --show-output

In one ARM64 Linux VM debug run against `2e2dd3d`, the second batch alone took 5,012 ms and failed the budget. With cooldown the first request took 5,015 ms and the five subsequent operations took 68 ms combined. This is a deterministic process suspension scenario with tiny payloads. It provides no sustained throughput or tail latency estimate.

## Native shutdown

Run from the repository root on Linux with the locked Rust dependencies cached.

```sh
CARGO_BUILD_JOBS=1 cargo build --offline --locked --manifest-path native/service/Cargo.toml --bin=forge-service --example forge-verify
native/service/target/debug/examples/forge-verify native-shutdown native/service/target/debug/forge-service
```

The fixture uses a disposable owner and IPv4 loopback. It holds back the final frame of a 1,048,611-byte upload until the owner reports draining and sends GOAWAY covering that stream. It sends SIGTERM again, requires a successful acknowledgement and clean exit, and reopens the store to verify every byte. It also checks idle frontend and router shutdown using three local owners.

## Local service image

Run the mocked Docker harness from the repository root with the storage
crate's locked dependencies cached.

```sh
cargo run --offline --locked --manifest-path native/Cargo.toml \
  --no-default-features --example service-image -- --self-test
```

Use the [live image smoke procedure](IMAGE_SMOKE.md) with a cached local
image to verify container readiness, volume persistence through restart,
and idle shutdown.

## Workload suite

Reproduce the [cluster and frontend trials](CLUSTER_LOAD.md) with the release executable. The [RAM wire suite](RAM_ADMISSION_TESTS.md) checks the first-hit and second-hit owner-call counts. Run the [Rust Bazel offline tests](../native/service/examples/bazel-evidence/README.md#offline-tests) and follow [Bazel weighted growth](BAZEL_GROWTH.md) for the live replay.

Run the native lifecycle replays from the repository root on Linux with cached Cargo dependencies. Use a private `TMPDIR` on the filesystem under test and run each workload separately.

    cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
      --bin forge-service --example allocation-replay --example restart-replay --example growth-replay \
      --example rolling-replay --example reconcile-replay --example scrub-replay
    service=native/service/target/release/forge-service
    examples=native/service/target/release/examples
    "$examples/allocation-replay" "$service" > allocation.jsonl
    "$examples/restart-replay" "$service" > restart.jsonl
    "$examples/growth-replay" plan "$service" > growth-plan.jsonl
    "$examples/rolling-replay" repair "$service" 4000 > repair-load.jsonl
    "$examples/reconcile-replay" "$service" 192 > reconcile-load.jsonl
    "$examples/scrub-replay" "$service" serial-first > scrub-serial-first.jsonl
    "$examples/scrub-replay" "$service" parallel-first > scrub-parallel-first.jsonl

The [allocation replay](ALLOCATION_LOAD.md) runs 16 churn cycles in each pin condition. The [restart replay](RESTART_COST.md) defaults to 64 and 1,024 objects at 4 KiB each. The restart matrix accepts up to four distinct counts, five trials and 4 or 16 KiB objects, subject to 64 MiB per cell and 4 GiB across the matrix. The [growth planner](GROWTH_PLANNING.md) uses the `plan` subcommand. Use `load` for the [fresh and prefilled expansion comparison](#after-expansion). The [rolling command](#rolling-owner-restarts) separately compares acknowledgement policies.

The [repair replay](REPAIR_LOAD.md) accepts 1,000–6,000 ms for the acknowledgement window. The [reconciliation replay](RECONCILE_LOAD.md) accepts 64–384 seed keys. The commands above use the defaults for both. The [scrub replay](SCRUB_LOAD.md) checks 256 replicated blobs in each timing case and runs the outage and cursor recovery checks after both modes. It defaults to `serial-first`. Keep driver and service revisions with the output. The legacy clients replaced by these replays are available at `98f2367`. Use the revisions named with individual measurements when reproducing historical results.

## Operator regression suite

Follow the [CLI contracts](CLI.md), [capacity fixture](CAPACITY.md), [reserve checks](SPACE.md), [repair status](REPAIR_STATUS.md), [growth estimate](ESTIMATE.md), [outage matrix](MATRIX.md), [cluster pressure](CLUSTER_PRESSURE.md) and [Bazel replacement replay](BAZEL_REBUILD.md). For larger experiments run the [weighted placement oracle](GROWTH_SHAPE.md) and [reconciliation workload](RECONCILE_LOAD.md).

## Maintenance and telemetry

Run the [Rust repository checks](#operator-checks), the [build-context fixtures and full check](BUILD_CONTEXT.md), and the [offline Helm sizing fixtures](SIZING.md#offline-verification). Follow the [CLI inventory](MAINTENANCE_COMMANDS.md), [configuration reference](NATIVE_CONFIG.md), [maintenance locks](MAINTENANCE_FENCES.md), [batch reclaim](RECLAIM_BATCH.md), [scrub](SCRUB.md), [mirror metrics](MIRROR_METRICS.md) and [RAM metrics](RAM_METRICS.md) guides for executable checks. Reproduce the [mixed admission](RAM_LOAD.md) and [allocation](ALLOCATION_LOAD.md) experiments with the release service.

## Read concurrency experiments

Use the [cold-wave fixture](RAM_COALESCING.md), [paired owner-call workload](RAM_LOAD.md), [stalled primary experiment](READ_FALLBACK.md) and [paired scrub sweep](SCRUB_LOAD.md). Run opposite orders and retain slower outcomes.

## Process loss and background work

Run the [restart matrix](RESTART_COST.md), [overlapping outages](STAGGER.md), [repair restart](REPAIR_RESUMPTION.md), [blocked queue comparison](REPAIR_FAIRNESS.md), [interrupted retry](RECLAIM_RESUME.md), [scrub contention](SCRUB_LOAD.md), [inventory expiry](CAPACITY.md) and [closed-output checks](MAINTENANCE_FENCES.md). The checkpoint fixture requires the debug build. Use release for timings.

## Verified ByteStream ranges

Run the service tests on Linux from the repository root.

    cargo test --locked --manifest-path native/service/Cargo.toml range
    cargo test --locked --manifest-path native/service/Cargo.toml --lib store::range_tests

Require exact original bytes across repeated chunks and a short tail. Alter ordered hashes and lengths independently. Check warm reads skip unrelated payload and reject faults anywhere in a touched chunk. Reopen to require whole-object verification. Exercise EOF on present and missing keys, direct-map collisions, in-flight proof replacement and isolation from whole-object flights. See the [range decision](decisions/0010-verified-ranges.md) for traffic bounds and delayed detection of unrelated corruption.

Measure owner process I/O using [range replay](RANGE_LOAD.md) and [retention write cost](WRITE_COST.md).

The [cluster wire fixture](RANGE_WIRE.md) checks router requests and response sizes using synthetic peers.

## Rust-only verification

Run from the repository root on Linux with the locked dependencies cached.

    cargo test --offline --locked --manifest-path native/service/Cargo.toml --test wire_contract --test process_lifecycle --test inventory_expiry --test slow_replica
    cargo test --offline --locked --manifest-path native/service/Cargo.toml --test inventory_expiry -- --ignored
    cargo test --offline --locked --manifest-path native/service/Cargo.toml --test transport_pressure --test telemetry -- --test-threads=1
    cargo test --offline --locked --manifest-path native/service/Cargo.toml --example bazel-evidence --example ram-load --example forge-verify --example image-contract --example dependency-check
    cargo test --offline --locked --manifest-path native/Cargo.toml --no-default-features --example service-context --example service-image
    cargo run --offline --locked --manifest-path native/service/Cargo.toml --example dependency-check -- native/service/Cargo.toml

The [inventory](INVENTORY_EXPIRY.md) and [slow replica](RUST_SLOW_REPLICA.md) checks use real time. Follow the [wire contract](WIRE_CONTRACT.md), [child lifecycle](RUST_PROCESS_HARNESS.md), [RAM workload](RAM_LOAD_RUST.md), [build context](TOOLING.md) and [Bazel replay](../native/service/examples/bazel-evidence/README.md) guides for detailed results and external tool requirements.

Linux CI includes the [transport pressure](TRANSPORT_PRESSURE.md) and
[telemetry](TELEMETRY_TESTS.md) targets in the default service tests.
The earlier Node clients remain available in Git history.

Linux CI runs the [Bazel evidence tests](../native/service/examples/bazel-evidence/README.md#offline-tests), the [image contract mocks](../native/service/examples/image-contract/README.md), and the [dependency graph guard](../native/service/examples/dependency-check/README.md).

## Retention fence transport race

When a victim fails verification the owner drops its server immediately. Run the Rust fixture on Linux.

    cargo test --offline --locked --manifest-path native/service/Cargo.toml --test retention_contract a_failed_victim_check_exits_without_replacing_the_damaged_extent

The tonic fixture recognizes the HTTP/2 `NO_ERROR` reset through the transport cause, and accepts a broken pipe or connection reset only with an actual I/O cause. It requires process exit code 1 within five seconds, the retention fence diagnostic, unchanged segment contents and the original object after restoration and reopen. A generic `INTERNAL` error fails the fixture.

The historical Node fixture at `96596a1` recognized only the exact grpc-js diagnostic when the client received an HTTP/2 `NO_ERROR` reset without status trailers.

## Hosted verification

Two serial Linux runs on PR #248 exhausted 35 minutes during Bazel
replay. The second took 4m52s to compile the default service tests and
17m35s to run them. Compare hosted wall time from workflow start through
both required checks, including cold compilation and queueing.

Windows always runs capacity and Bazel HTTP checks. Linux always checks
native storage, documentation, configuration, launchers, images, charts
and the CI drivers. For pull requests the [planner](../scripts/verify-plan.sh)
compares the tested merge to its exact first parent, counting both sides
of renames. Markdown under docs and the root README need no service
suites. Scoped fixture changes combine the relevant suites. Shared Rust
helpers, production code, unknown paths, missing or empty diffs, pushes
(including tags) and manual dispatch select the complete plan.

The full plan has 18 isolated Linux jobs, including ten
[default Cargo shards](../test/ci/README.md), plus Windows. Each suite
has ten minutes with unchanged command deadlines. Linux requires every
planned completion at the tested SHA and successful planner and matrix
results. Publishing a tag requires both platform checks.

Hosted `tests-4` also runs the [strict and two-ack loss drills](#standard-three-ack-pool)
serially, after its default shard. The [driver](../test/ci/voter-loss.sh)
fetches the 23,996,548-byte Linux AMD64 archive from the official
[etcd v3.7.5 release](https://github.com/etcd-io/etcd/releases/tag/v3.7.5).
It checks the pinned object generation's size and
[published SHA-256](https://github.com/etcd-io/etcd/releases/download/v3.7.5/SHA256SUMS)
before extracting only `etcd` and `etcdctl`. Each test uses disposable
loopback processes and must report exactly one named pass within 130 seconds.
This checks process loss on one host. Voters remain running during the faults.

The separate `voter-owner-loss` job runs two exact, ignored cases serially:
`replace::strict::strict_standard_loss_refuses_new_owner` and
`deferred_cut::deferred_download_finishes_exactly_after_its_owner_is_lost_after_progress`.
The strict case checks command refusal, unchanged catalog metadata and verified
reads after owner loss. The two-ack case checks completion of an open client
response by consuming one verified frame, observing source death, and then
consuming the remaining exact bytes through clean EOF without another source
attempt. Transport may already have buffered the remaining response.
Each case has a 130-second deadline and a five-second kill grace. The job has
12 minutes including setup and the locked harness build.

On an isolated Linux AMD64 worker with the locked service dependencies
cached, run from the repository root with an absolute, executable scratch
directory in `RUNNER_TEMP`. The [controls](../test/ci/voter-loss-test.sh)
use local substitutes and require no network. The second command needs HTTPS
access to the release archive. Both use Bash, jq, GNU coreutils, util-linux
and procps. The live run also needs Cargo, curl and GNU tar.

```sh
bash test/ci/voter-loss-test.sh
bash test/ci/voter-loss.sh
bash test/ci/voter-loss.sh voter-owner-loss
```

Linux selects [service example harnesses](../test/ci/README.md#example-tests)
from locked Cargo metadata. The default shards still build ordinary
examples. The `examples` suite tests them except for the targets assigned
to `guest-tools`, which retains its feature-specific checks. The isolated
Rust guard parses the manifest with `toml` and rejects custom
example harnesses before Cargo can run their application entry points.

From the repo root fetch the guard dependencies, then run the offline checks.

```sh
cargo fetch --locked --manifest-path test/ci/example-guard/Cargo.toml
bash test/ci/verify-test.sh
bash test/ci/service-test.sh
bash test/ci/examples-test.sh
GITHUB_EVENT_NAME=workflow_dispatch bash scripts/verify-plan.sh
```

Replay a listed suite with `bash scripts/verify-linux.sh SUITE` in a
clean Linux checkout with the runner tools and a private `RUNNER_TEMP`.

## Trusted local direct first use

On Linux as the ordinary service user run the two focused process cases.

```sh
cargo test --locked --manifest-path native/service/Cargo.toml --test cycle_owner direct_
```

The first case reconstructs the durable spent cut and moves a complete
foreign same-UID and same-quota store under the original parent. Both
init and serve must refuse with unchanged index and control bytes.
The second case checks an incomplete grant, changed quota, exact
committed replay, strict same-pin restart and exact bytes after an abrupt
stop, and refusal before readiness on blank or moved media. These are
local process and modeled control publication cuts.
