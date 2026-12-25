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

Set `ETCD` and `ETCDCTL` to the supplied executable paths. For the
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
`PASS quorum-drill` line covers the failure scenarios above.
[Growth probe receipt contract](../native/service/examples/quorum-growth-probe/README.md)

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
