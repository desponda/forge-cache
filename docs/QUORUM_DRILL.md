# Local quorum drill runbook

Use `quorum-drill` to exercise two Forge routers, three etcd voters and
one triple of payload owners in a disposable Linux environment. The
controller injects process loss and runs a separate REAPI probe against
the surviving or restarted routers. Use synthetic data and an isolated
IPv4 loopback network with procfs mounted. The controller must be able
to read its children's `/proc/<pid>/fd` and `/proc/<pid>/net/tcp`.

The controller keeps the bootstrap placement throughout this drill.
Use the separate [online quorum growth procedure](QUORUM_GROWTH.md)
to exercise preparation, interruption, takeover, abort and cutover.

For client-visible failover, repeat the drill with either
[`--endpoint-failover` or `--endpoint-mid-read`](../native/service/examples/quorum-drill/ENDPOINT.md).
The first switches routers between completed calls. The second cuts a
bounded response after the client verifies its first 64 KiB and requires
an independent whole read on the same channel. Both run the owner outage,
minority and cold-recovery checks as well as
[quorum health probes](QUORUM_HEALTH.md).

### Observed endpoint recovery

An ARM64 Linux guest with etcd 3.7.5 and ext4 ran both modes on loopback.
In a completed-call switch the standby served the original record, accepted
a fresh write and served the new record on the same client address. In
two mid-read runs the original stream failed after 65,536 verified bytes.
In each run one whole-read retry on the original channel verified all
131,089 bytes and the seeded action, with no writes during the switch.

Each of these three runs reported three responding owners, then two during
the planned outage. Each refused four writes without a voter majority and
verified all 24 acknowledged records through each router after a cold
restart. The relay used a controlled switch. These runs do not establish
automatic failure detection, recovery of ambiguous writes or availability
across physical hosts.

## Prepare and run

Use matching Linux etcd and etcdctl 3.7.5 executables and build Forge and
the probe from the same checkout. Supply explicit paths to trusted
executables for all four child programs. Run them directly without
wrappers that fork or change listeners. Set `TMPDIR` to an existing
private scratch directory on a disposable volume with room for three
owner stores and three etcd backends and WALs. The controller creates its
own mode `0700` directory there, starts its children with cleared
environments, and allocates the loopback ports. Keep the logs outside
the controller's temporary directory. [Controller executable contract](../native/service/examples/quorum-drill/README.md)

From the repository root, build the ordinary loopback binaries.

```sh
CARGO_BUILD_JOBS=1 cargo build --offline --locked \
  --manifest-path native/service/Cargo.toml --bin forge-service \
  --example quorum-drill --example quorum-probe
drill=native/service/target/debug/examples/quorum-drill
forge=native/service/target/debug/forge-service
probe=native/service/target/debug/examples/quorum-probe
```

Set `ETCD` and `ETCDCTL` to absolute paths for the supplied executables. For the
router replacement, metadata majority and minority, and single-owner
outage checks, use the default invocation.

```sh
"$drill" "$ETCD" "$ETCDCTL" "$forge" "$probe"
```

Add `--cold-recovery` to exercise the all-payload-owner outage and cold
process reopen.

```sh
"$drill" "$ETCD" "$ETCDCTL" "$forge" "$probe" --cold-recovery
```

Save stdout, stderr, the controller exit status and the build revision.
The controller uses `quorum-init`, `quorum-router` and the ordinary
owner CLI. For the separate seven-guest fixture, stage a Linux service
binary built with `--features guest-lab`. Its role scripts use
`guest-quorum-init`, `guest-quorum-router` and `guest-owner` on isolated
guest links. The guest fixture has its own launcher and receipts.
[Seven-guest procedure](../test/guest/quorum/GUEST.md)

## Read the result

Require exit status zero, the terminal line below, and the expected
probe and fault lines in order. Each `quorum-probe-receipt` line records
a validated JSON receipt for the mode, router port and half-open ID
range. In particular, `unavailable` succeeds only when its own
assertions about protocol refusals pass. An exit error or timeout from
the probe fails the drill. [Probe modes and receipt contract](../native/service/examples/quorum-probe/README.md)

| Phase | Required observation |
| --- | --- |
| Healthy and one voter stopped | Router A seeds IDs 0–11, then 12–23 with `m1` stopped. Router B verifies the acknowledged records in each phase. |
| Router replacement | A new router A verifies all 24 acknowledged records while `m1` remains stopped. |
| Two voters stopped, then restored | Router A observes refusal for fresh IDs 24–27. After `m1` and `m2` reopen, all three voters pass health and router B verifies definitive absence of IDs 24–27 and exact records for IDs 0–23. |
| One payload owner stopped | Router A verifies IDs 0–23 and observes refusal of new writes to their companion range starting at 2147483648. |
| All payload owners stopped, cold variant | With all three voters healthy, `owner-outage` on IDs 0–1 requires zero verified bytes, refused action reads and replacements, refused blob resubmissions and eight retryable presence failures. Two missing-blob queries and all six published upload queries must report an owner failure. Unpublished upload queries must still miss. |
| Cold process reopen, cold variant | After all previous children are reaped, the controller reopens the same voter and owner directories on their prior ports. It verifies the unchanged config bytes and owner directory, index and payload file identities. Both routers check the full 24-record companion range is missing and verify all 24 original records. |

```text
PASS quorum-drill acknowledged=24 minority_rejected=4 read_only_verified=24
```

The cold variant appends `cold_verified_per_router=24` to that line.
Absence through a router establishes the publication result. To check
what was written to an individual surviving owner during a refused
write, use a separate fixture that keeps the stores and makes the
direct checks. [Direct owner ledger](../native/service/examples/quorum-probe/README.md#direct-owner-ledger)

## Evidence for an append

The [quorum growth runner](../test/guest/quorum-growth/run.sh) uses two
owner triples and the same immutable bootstrap file across router
restarts. It saves the original, pending and committed placement evidence
and matches owner pins to the catalog. A router restarted during prepare
must still read from the old placement. The runner interrupts the copy
worker, checks that its claim persists and proves that an exact takeover
fences the prior claim. A successful traffic receipt followed by a
linearizable read of the same pending CONFIG revision establishes progress
before cutover.

After cutover, require an active generation 2, the expected ordered pins
and exact reads through both routers. The separate [guest cold reopen
check](../test/guest/quorum-growth/vm/reopen.sh) requires 256 items verified
on both routes and 768 copies verified on their active owners, including
128 items assigned to the new triple. Use its receipts together with the
retained bootstrap and catalog revision. The fixed-placement drill's
`PASS quorum-drill` line covers only the fixed-placement scenarios.
Check the append receipts separately.
[Growth probe receipt contract](../native/service/examples/quorum-growth-probe/README.md)

### Owner-local destination checks

Use the [fresh-boot transfer trial](../test/guest/quorum-growth/vm/TRAFFIC.md)
to compare the copy worker with `FORGE_LOCAL_VERIFY=0` and `1` in the
ten-guest layout. Keep all three destination owners opted in across arms.
Use the guest-lab `guest-quorum-grow` command for this trial. The loopback
equivalent is `quorum-grow`. Both use the enrolled acknowledgement policy
and require verification on all three destinations before activation.
The trial uses strict three-ack enrollment and pairs runs within each
starting condition, empty or restaged destinations.

Keep the flag unset or `0` on serving quorum routers, init, status,
prepare and abort. A refusal from an unavailable
verifier or a bad receipt leaves the append pending. Check status and
the worker revision before resuming a stopped worker. Retain the
destination audit, CONFIG receipts and both bounded NIC snapshots.
The transfer trial ends on the first boot and has no foreground clients
in the measured worker interval. [Rollout and failure handling](QUORUM.md#verify-on-the-destination-owners)

### Missing verifier and worker takeover on loopback

Use `verify-negative` in a single disposable Linux BusyBox guest with
procfs, IPv4 loopback up, and an empty writable ext4 volume at `/data`.
Use the [warm loopback prerequisites](../test/guest/quorum-growth/README.md#warm-loopback-drill).
Build both binaries from the same checkout on a Linux host that matches
the guest architecture. Set `ETCD` and `ETCDCTL` to the matching 3.7.5
executables and `SHARE` to the private directory mounted read-only at
`/host` in the guest.

```sh
CARGO_BUILD_JOBS=1 cargo build --offline --locked --release \
  --manifest-path native/service/Cargo.toml --bin forge-service \
  --example quorum-growth-probe
release=native/service/target/release
growth=test/guest/quorum-growth
install -m 0755 "$release/forge-service" "$SHARE/forge-service"
install -m 0755 "$release/examples/quorum-growth-probe" "$SHARE/quorum-growth-probe"
install -m 0755 "$ETCD" "$SHARE/etcd"
install -m 0755 "$ETCDCTL" "$SHARE/etcdctl"
install -m 0644 "$growth/run.sh" "$SHARE/growth.sh"
install -m 0644 "$growth/abort.sh" "$growth/verify-negative.sh" "$SHARE/"
```

After guest setup, run this command. If the initrd invokes `/host/run.sh`
without arguments, stage a wrapper there that executes the same command
after setup. The runner sources `/host/abort.sh` and
`/host/verify-negative.sh`.

```sh
sh /host/growth.sh verify-negative
```

The two preflight abort cycles require `acks=3`, `repairs=0`, and
160 objects and 160 actions under generation 1. The third prepare
retains those two recorded aborts. All owners start with the verifier
disabled. The direct preflight accepts a CAS miss for moving ID 44 from
any destination. The opted-in worker must exit 1 with `Unimplemented`,
retain its claim under the unchanged pending CONFIG, and leave all three
destination segments empty. Both routers must still verify the 160 seeds.

The runner strictly reopens the three destinations on their original
volumes and ports with verification enabled. The source owners keep
verification disabled. Resume uses the failed worker's exact claim and
must record a newer claim before activating generation 2 with the
prepared pins. Require both routed verifications and a direct audit of
480 assigned copies, including 252 copies of the 84 moved objects. Keep
`/data/evidence` and the console. Require clean shutdown, exit zero,
and `complete seeds=160 verified=160 copies=480`. The retained ARM64
run recorded failed claim 328 followed by takeover claim 329 and a
clean guest exit. This drill changes processes within one guest boot.

### Pending destination loss and retry

Use the [pending-loss guest setup](../test/guest/quorum-growth/README.md#pending-destination-loss-on-loopback)
to run `sh /host/growth.sh batch-first` and `sh /host/growth.sh stream-first`
on separate fresh guests and empty ext4 disks. Both modes enroll two-copy
catalogs. The runner owns the fault and recovery sequence. Keep
`/data/evidence`, the console and the exit status for each mode.

| Phase | Required observation |
| --- | --- |
| Prepare and fault | Seed ID 255 supplies one blob and one action. The weight-one prepare is at generation 1 with zero repairs and no worker claim. The runner kills pending owner 5 on port 19105 and confirms exit 137 before the trigger. Both routers still verify the seed. |
| Trigger | The first new write is CAS batch ID 256 in `batch-first` or ByteStream ID 257 in `stream-first`. `loss-trigger.out` records exactly one acknowledgement. Before any other write, `loss-trigger-status.out` records generation 1 active on the original triple, two objects, one action, one abort, and zero repairs. The CONFIG revision advanced. The runner issues no operator abort and starts no copy worker in this phase. |
| Continue | The remaining five blobs publish on the active placement. IDs 256–261 are split by protocol, even IDs through CAS batch and odd IDs through ByteStream. `loss-written.out` records seven objects, one action, one abort, and zero repairs. |
| Process reopen | The runner kills both routers and all three original owners, then reopens the same original stores and ports with pending owner 5 still down. The bootstrap hash, active CONFIG bytes and revision, and catalog status match the pre-reopen evidence. `loss-audit.out` checks 21 exact original copies for IDs 255–261 against the enrolled pins, all seven ByteStream reads through router B, and correct complete status and size for the three ByteStream uploads. The probe also rechecks the seed through both routers. |
| Retry and cutover | The runner reopens owner 5 on its original store and retries growth with both routers running. Generation 2 activates with the original prepared pins. `direct-all.jsonl` checks all seven items on their assigned destination triple, 21 exact destination copies. `verify-seed.jsonl` rechecks the seed blob and action through the routers. `loss-final.out` records both triples, `acks=2`, seven objects, one action, one abort, and zero repairs. `loss-final-probe.out` checks the full status against the committed CONFIG revision. Both routers must return the correct bytes and complete upload status for all seven objects, totaling 14 reads and 14 status checks. |

Require exit zero and the terminal `pending_loss_complete` marker in the
console and timeline. Its suffix is
`objects=7 source=21 destination=21 generation=2`. Match `order` to the
requested mode and retain the trigger, continue, audit and final status
receipts. A missing terminal marker or an inconsistent revision or pin
invalidates the run.

The recorded `batch-first` and `stream-first` runs each used one fresh
Linux ARM64 guest with its own ext4 disk, six owners, three etcd 3.7.5
voters, and two routers. Each recorded seven blobs, one action, one
abort, zero repairs, 21 verified original copies, and 21 verified
destination copies, with the seed action rechecked after cutover. These
runs exercise process loss and strict store reopen within each running
guest. Outage latency, cold reboot, and multi-host recovery are outside
this evidence.

## Combined owner and voter outage after an append

Run the `repair` mode of the [growth runner](../test/guest/quorum-growth/run.sh)
in a single disposable Linux BusyBox guest. Use the [warm loopback guest
setup](../test/guest/quorum-growth/README.md#warm-loopback-drill) with
loopback enabled, procfs mounted, a fresh writable ext4 volume at `/data`,
and an outer guest deadline of at most 900 seconds. The runner has a
780-second internal budget. It starts all six owners, three voters, and two
routers on guest loopback. Allow room for six owner segments capped at
64 MiB each, their indexes, and three 16 MiB etcd backends plus WALs,
snapshots and evidence.

Build the service and growth probe for the guest architecture from the
same checkout. For a matching Linux build host with dependencies cached,
run the following from the repository root.

```sh
CARGO_BUILD_JOBS=1 cargo build --offline --locked --release \
  --manifest-path native/service/Cargo.toml --bin forge-service \
  --example quorum-growth-probe
sh test/guest/quorum-growth/test-outage-evidence.sh
```

Stage `forge-service`, `quorum-growth-probe` and the matching Linux
etcd and etcdctl 3.7.5 executables under `/host`. Stage `run.sh`,
`faults.sh`, `debt.sh`, `repair.sh` and `outage-evidence.sh` from
`test/guest/quorum-growth/` in the same share. Run inside the guest.

```sh
sh /host/run.sh repair
```

The runner sets `FORGE_MIRROR_ACKS=2` on the catalog commands and
routers, starting at bootstrap. To inspect an active repair-mode
catalog from the guest while its voters are serving, use the same profile.

```sh
FORGE_MIRROR_ACKS=2 /host/forge-service quorum-status /data/catalog.conf
```

The two-copy profile is fixed in the bootstrap. The fixed-placement
`quorum-drill` above retains its original strict policy.

| Stage | Required observations |
| --- | --- |
| Seed and append | Both routers verify ID 255. The weight-one append from generation 1 produces an active generation 2. Direct readback matches the committed pins and all three copies of the seed on the appended triple. |
| Disconnect owner and voter | The runner checks a linearizable CONFIG read on each of three original voters, kills and reaps owner 6 on port 19106 and voter 3 on client port 19203, then checks the surviving two voter identities and linearizable CONFIG reads. Both routers still verify ID 255. |
| Concurrent publication | Two lanes on routers 19000 and 19001 write IDs 256–263 and verify each completed write through the opposite router. The 33-row receipt must show eight CAS acknowledgements, eight ActionCache acknowledgements, eight exact peer-route verifications, and positive overlap between the first CAS writes. IDs 256–261 are assigned to the affected triple and create six repair obligations. IDs 262–263 go to the healthy original triple. |
| Cold router processes | Kill and reap both routers with the owner and voter still down. Reopen the routers on their original ports using the retained bootstrap. Require all nine blobs and actions through both routes, six unchanged exact obligations, and the same active generation and CONFIG revision. |
| Owner recovery with two voters | Strictly reopen owner 6 on port 19106 with its original index and segment. The runner polls for the debt count to fall from six to zero without new uploads. Require the six immutable blob receipts and independently read 27 copies across the current pinned owners for IDs 255–263. Seven items belong to the appended triple. |
| Voter recovery | Reopen voter 3 on its original backend, WAL, and client and peer ports. Require linearizable reads from all three original voter identities, zero debt, unchanged CONFIG bytes and modification revision, and a final exact read of all nine records through both routers. |

The disconnect uses SIGKILL with exit 137. The final shutdown requires
routers and owners to exit zero on SIGTERM, and voters to exit 0 or 143
after SIGTERM. Voter fences allow at most 12 attempts within 15 seconds.
The repair loop allows a 45-second retry window and up to 90 status
attempts, with up to 12 seconds per status command.

Keep the console, exit status, binary hashes and `/data/evidence`.
The timeline records the stop and reopen order. `outage.out` contains the
per-ID chain and summary. The `debt-outage-*` artifacts compare the exact
sealed counter and queue rows and check the six immutable blob receipts
at the queue snapshot revision. The direct read receipt also checks the
ordered owner pins against the committed roster. To replay the offline
outage receipt check on a retained file, run the following.

```sh
sh test/guest/quorum-growth/outage-evidence.sh /path/to/evidence/outage.out
```

Require exit zero and the terminal guest marker below. A retained ARM64
Linux guest console recorded this marker, six outstanding obligations
through both router restarts, zero debt before voter 3 rejoined, and
57,414 microseconds of first-write overlap. The debt snapshots were at
catalog revision 29 before repair and 30 afterward. CONFIG stayed at
modification revision 7. These time and revision values are specific to
that run.

```text
QUORUM_GROWTH … outage_complete objects=9 actions=9 routes=18 copies=27 repaired=6 owed=0
```

This mode exercises process loss on one guest after placement is active.
The router processes restart in the running kernel. Host loss, power
loss, failures during an active copy, loss of a second voter or a
second owner in the same triple, and sustained repair capacity require
separate evidence. The receipt's overlap measurement establishes concurrent first
writes in this cohort. [Probe contract](../native/service/examples/quorum-growth-probe/README.md) · [Production verification gates](PRODUCTION.md#evidence-required-before-release)

### Ten-guest outage and cold replay

Use the [ten-guest outage procedure](../test/guest/quorum-growth/vm/OUTAGE.md)
to place the six owners, three voters and control on separate guest
volumes. Build with `--features guest-lab` and stage
`vm/boot.sh` as `/host/run.sh` and the main runner as `/host/growth.sh`.
In the fresh phase the boot script dispatches `growth.sh guest-repair`.
The host coordinates the owner and voter markers with guest receipts.
After ordered recovery and clean shutdown, boot those volumes again in
the original slots.

From the repository root, supply the saved log directory as `ROOT`.
It must contain `fresh/` and `reopen/`, each with `node1.log` through
`node10.log` and `host.log`.

```sh
CARGO_BUILD_JOBS=1 cargo run --release --locked --offline \
  --manifest-path native/service/Cargo.toml --example quorum-guests -- outage "$ROOT"
```

Require exit zero and `forge-quorum-outage-guests-v1`. The offline replay
requires both clean guest boots per slot, exact outage publication and
verification receipts, and unchanged catalog status and ordered owner
pins across reboot. It binds the nine owner and voter volume receipts
to their fresh boot IDs. Switch rows must match the phase, control boot
and network slot. Keep the launcher logs as evidence of cross-guest timing
and disk assignments. Earlier captures missing the fresh catalog and
copy summaries or the cold volume receipts fail replay. The separate
seven-guest profile still uses `quorum-guests ROOT`.
[Verifier input and output](../native/service/examples/quorum-guests/README.md#ten-guest-owner-and-voter-outage)

The complete capture passed with 20 unique boots, nine matched role
volumes, six repairs before and after router replacement, and zero repairs
before voter rejoin. CONFIG stayed at revision 7. The verifier accepted
18 routed checks and 27 active copies across nine objects and actions.
The 64,330-microsecond client CAS overlap and three drop-free switch
networks per phase describe this single-host correctness run. Qualify
physical-device costs, independent host failures and power-loss behavior
separately.

### Retry ordering and metrics fixtures

The [Linux test filters](VERIFICATION.md#quorum-router-metrics-and-repair-retries)
exercise two real routers with scripted loopback catalog and owner peers.
The repair meter uses one 64 KiB object and releases three sweeps per
router. It holds the next page request from each router while counting
the completed attempts. The current fixture records reads, complete
payloads, bytes and probes on both healthy owners after every sweep and
requires no increase after the first. It also requires two scripted gRPC
`Unavailable` replies per sweep over live connections, zero repair writes
and no ticket retirement. A disconnect partway through streaming is a
separate failure case.

| `catalog_presence` test filter | Baseline `2d2c162` | Candidate `9de4a03` |
| --- | --- | --- |
| `repair_meter::unavailable_catalog_repair_bounds_duplicate_source_downloads` | 12 healthy payloads, 786,432 bytes | Passed the four-payload and byte limits |
| `repair_meter::slots::unavailable_middle_preserves_the_ticket_without_wasted_reads` | 6 healthy payloads, 393,216 bytes | Passed the four-payload and byte limits |
| `repair_meter::slots::unavailable_first_preserves_the_ticket_without_wasted_reads` | Passed | Passed |
| `metrics::quorum_metrics_show_only_the_committed_group_prefix_without_catalog_rpc` | Router refused `FORGE_INVENTORY_PORT` at startup | Passed |

The saved ARM64 Linux runs recorded 8 of 11 integration tests passing
on the baseline and 11 of 11 on the candidate. The successful retry
fixtures report a pass without printing exact payload counts. The
results demonstrate bounded retry traffic for the single-ticket fixture.
Sustained contention, recovery timing and physical network costs require
separate trials.

## Limits and failure diagnosis

The controller budgets 180 seconds for the normal run and 270 seconds
for cold recovery. Forge listeners have 15 seconds to announce readiness.
Probe and initialization commands have 30 seconds each. An etcd health
phase has 20 seconds across the selected members and can finish an
in-flight check of at most three seconds. The controller captures up to
8 KiB per child output stream. The owner limits are a 16 MiB segment,
1,024 objects and 4,096 parts per owner. The etcd backend quota is 16 MiB
per voter. Reserve separate space for the owner index and etcd WALs and
snapshots. [Controller limits](../native/service/examples/quorum-drill/drill.rs)

- **Startup or listener ownership failure.** Check the named child and
  its output tails. Confirm that the four paths resolve to executable
  files for the running Linux architecture, that procfs inspection
  works and that the child owns the announced `127.0.0.1` port. A
  `reserve loopback port` error points to a port conflict, including on
  fixed-port reopen. Use a fresh isolated environment for a repeat.
  [Listener checks](../native/service/examples/quorum-drill/process.rs)
- **etcd health or initialization failure.** Use the named voter or
  `forge quorum-init` diagnostic to locate the failed phase. When a
  voter exits unexpectedly, check its output tails for bind, volume or
  WAL recovery errors. A health deadline can include the last failing
  `etcdctl endpoint health` diagnostic. [Health and initialization checks](../native/service/examples/quorum-drill/drill.rs)
- **Probe or receipt failure.** Use the reported mode, port and range
  to distinguish failed publication, incorrect bytes, missing refusal
  evidence, or a malformed or truncated receipt. Keep the last valid
  receipt and the failure diagnostic. [Receipt checks](../native/service/examples/quorum-drill/probe.rs)
- **Cold reopen or cleanup failure.** A changed config or owner file
  identity, a failed strict store open, or the wrong reopened port
  invalidates the run. The controller normally kills and reaps its
  direct children and removes the scratch tree on exit, including on
  error. This assumes the kernel can reap the children after SIGKILL.
  If the controller itself is killed or reports cleanup failure, check
  the disposable environment for surviving children and scratch data
  before reusing it. [Cold reopen and cleanup](../native/service/examples/quorum-drill/drill.rs)

This drill exercises process failure and reopen on one host. Host loss,
power loss, network partitions and physical-device costs require
separate evidence. [Production verification gates](PRODUCTION.md#evidence-required-before-release)
