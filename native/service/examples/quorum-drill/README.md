# Local quorum drill

See the [endpoint checks](ENDPOINT.md) for `--endpoint-failover` and
`--endpoint-mid-read`. Each option includes cold recovery, healthy and
degraded owner probes and a stable client address across a router change.

Build the example from a checkout containing the quorum CLI. Supply local
executables for etcd and etcdctl 3.7.5, the Forge service, and the independent
quorum probe. Run in an isolated disposable Linux environment with loopback
and a mounted procfs. Use paths to trusted binaries because the drill executes
them directly. Allocate a private temporary volume with room for three etcd
WALs and three owner stores.

```sh
CARGO_BUILD_JOBS=1 cargo build --offline --locked \
  --manifest-path native/service/Cargo.toml --example quorum-drill
native/service/target/debug/examples/quorum-drill "$ETCD" "$ETCDCTL" "$FORGE" "$PROBE"
```

The drill clears child environments and creates fresh private data directories
as well as a new quorum configuration. Owner and router startup use port
zero. etcd uses six ephemeral loopback ports reserved by the drill and
released for the corresponding child at startup. The check of
`/proc/<pid>/fd` and `/proc/<pid>/net/tcp` confirms listener ownership before
health checks or probes. A conflicting bind fails the run. The probe receives
a mode, router port, starting index and count, in that order. It must return
zero only when all assertions for that mode hold, including protocol-level
refusal in `unavailable` mode. The harness treats a nonzero probe exit or a
timeout as failure in every mode. It also requires exactly one
`forge-quorum-probe-v1` JSON receipt on stdout and checks the mode, port,
range, record counts, verified payload bytes and refusal evidence. The
validated receipt is emitted on a `quorum-probe-receipt` line.

The independent probe checks 12 committed records through a second router,
then 12 more with one etcd process stopped. Both sets must survive router
replacement. With two etcd processes stopped, the probe must observe
unavailability for four fresh records. The same etcd directories and ports
are used on restart and all members must pass health. Through the second
router, `missing` checks IDs 24–27 for definitive absence before `verify`
checks the 24 acknowledged records. With one storage owner stopped, the
restarted router must pass the probe's read-only checks for those records.
That phase attempts new writes to the reserved companion range.

Append `--cold-recovery` to also exercise total payload-owner loss and a
full process shutdown and reopen.

```sh
native/service/target/debug/examples/quorum-drill \
  "$ETCD" "$ETCDCTL" "$FORGE" "$PROBE" --cold-recovery
```

After the one-owner trial, the controller kills and reaps the other two
owners and checks all three etcd members for health. While every owner is
down, `owner-outage` checks acknowledged IDs 0 and 1. Its receipt requires
two refused action reads, two refused action replacements, six refused
blob resubmissions, eight retryable presence failures, and zero verified
records or bytes. Inside the probe, BatchReadBlobs and ByteStream.Read must
emit zero payload bytes, all six published upload queries must return a
retryable owner failure, and both unpublished companion uploads must return
`NOT_FOUND`.

The controller then kills and reaps both routers and all three etcd members
before starting any replacements. All replacement listeners use their
pre-shutdown ports.
The three etcd members reopen their original directories and must pass health.
All three owners reopen their original directories with strict existing-store
checks. The controller
checks directory, index and segment device and inode identities and compares the
quorum configuration against the bytes saved after initialization. Through
each of the two new routers, `missing` checks the entire 24-record companion
range starting at ID 2147483648, and `verify` checks all 24 original records
including their final action results. A passing result includes
`cold_verified_per_router=24`. These checks establish router-visible absence
and integrity. A direct owner audit is needed to determine whether a refused
write left partial bytes on an individual owner.

The controller gives foreground work 180 seconds overall. Individual probe
and initialization calls have a 30-second deadline, listeners have 15 seconds
to announce readiness, and each etcd health phase has a 20-second budget
apart from an in-flight check of at most three seconds. It reaps its direct
children on completion or error and keeps at most 8 KiB per output stream for
diagnostics. These bounds assume the supplied executables stay in their
original processes and the kernel can reap them after SIGKILL. The final
PASS line requires all phases to succeed. The cold variant has a 270-second
overall budget and uses the same per-operation deadlines.

This single-host exercise checks process-loss behavior over loopback.
Network partition, power-loss durability, multi-host recovery and
physical-device costs require separate trials.
