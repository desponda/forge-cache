# Quorum pressure and recovery

Run one arm in a disposable Linux guest. The launcher starts three etcd
voters, six standard owners in two equal groups, and two independent routers
with two acknowledgements enabled and router RAM disabled. Use trusted local
etcd and etcdctl v3 binaries. The [quorum lab](../../../../docs/QUORUM.md#start-a-disposable-cluster)
uses 3.7.5. Build for the guest architecture from a checkout with a populated
locked dependency cache.

```sh
cargo build --locked --offline --release --jobs 1 \
  --manifest-path native/service/Cargo.toml \
  --bin forge-service --example quorum-load --example quorum-pressure
```

Stage the five executables in `/host` for the commands below. Use an idle
guest and keep its CPU count, memory and backing filesystem fixed across
matched arms. Each Forge subprocess uses two Tokio workers. Allow at least
1 GiB of private writable scratch per retained run for the owner stores,
voter data and evidence. Each owner serves the capacity probe with
`FORGE_PREFILL_SOURCE=1` and has a 32 MiB byte cap, 4096 object
slots and 8192 part slots. Each voter has a 16 MiB backend quota and
retains up to two WAL files and two snapshots. Keep TCP ports 19000–19001, 19101–19106,
19201–19203 and 19301–19303 free on IPv4 loopback. Run arms serially, each
with a fresh guest or otherwise identical isolated environment and an
absent output directory under an existing private parent. The launcher
creates that directory with mode 0700 and retains it after exit.

```text
quorum-pressure [--striped] ETCD ETCDCTL FORGE LOAD NEW_ROOT healthy|owner-down receipts|singletons 1|4|16 [FIRST COUNT]
```

The defaults are IDs starting at 100000 and 1024 distinct 4 KiB objects.
Supply both optional values together. The count must be between the
client count and 4096, and the last ID must fit in an unsigned 64-bit
integer. `receipts` offers up to 16 objects per timed write RPC.
`singletons` offers one. Each client writes to its assigned router and
reads from the opposite router. Repeat at 1, 4 and 16 clients with both
modes, holding the corpus and guest allocation fixed for each comparison.
See the [load receipt format](../quorum-load/README.md#interpret-pressure-readback-and-reconciliation)
for the RPC and item-level status fields.

Pass `--striped` first to initialize a fresh striped standard catalog.
Use the same workload for both arms. The report identifies the requested
accounting policy. A pass also requires an observed eight-lane distribution
matching the generated digest corpus, with unchanged limits and valid
modification revisions. The shared arm must have no lane field. A failed
run may have stopped before it reached a profile check. Inspect the
original payload and counts before comparing the arms.

Always build the loader and pressure verifier together, even for
a historical service comparison. The verifier requires
[ordered timing evidence](../quorum-load/README.md#separate-successful-calls-from-fast-refusals)
and rejects earlier receipts without it. It reconstructs the lane and
pooled percentiles from the timed call outcomes before interpreting
a refusal. A good RPC status with a refused item is excluded from the
successful-call distribution. The 1 MiB input cap is unchanged.

## Healthy and historical baseline

```sh
/host/quorum-pressure /host/etcd /host/etcdctl /host/forge-service \
  /host/quorum-load /tmp/pressure-healthy-4 healthy receipts 4 \
  > /tmp/pressure-healthy-4.json
```

A passing healthy arm exits 0. It requires complete measured
acknowledgements, catalog receipts and readback with zero repair debt.
It then stops the routers and owners, checks the exact catalog on the
still-running voters, and stops the voters.

For an admission comparison, stage a separate release `forge-service` from
the baseline checkout, using the same locked, offline build command for
the service binary. The parent of the admission change is `76387e23`.
Keep the launcher, `quorum-load`, etcd, workload and guest settings identical
between arms. Preserve a refused baseline as a failed trial with its exit
code and raw receipts.

```sh
if /host/quorum-pressure /host/etcd /host/etcdctl /host/forge-service-baseline \
  /host/quorum-load /tmp/pressure-baseline-16 healthy singletons 16 \
  > /tmp/pressure-baseline-16.json; then
  status=0
else
  status=$?
fi
printf '%s\n' "$status" > /tmp/pressure-baseline-16.exit
```

Compare counts and statuses alongside `load.write.elapsed_ns`,
`load.cross_read.elapsed_ns` and their RPC percentile samples. Refusals are
included in those samples. Use
`load.catalog.acknowledged_commit_bytes_per_second` for logical useful write
throughput when the audit produced it. Keep RPC refusal, item refusal and
commits without a confirmed reply distinct. Later reconciliation cannot turn
a measured refusal into a success. On a reported pressure code, the outer
error identifies the phase, lane, router and RPC or item level. Keep
`load.out` for the full status and cause counts. A qualifying run also
checks those ledgers, the reported percentiles against the raw RPC samples,
and the acknowledged byte rate against the timed write interval.

## Owner outage

```sh
/host/quorum-pressure /host/etcd /host/etcdctl /host/forge-service \
  /host/quorum-load /tmp/pressure-outage-4 owner-down receipts 4 \
  > /tmp/pressure-outage-4.json
```

The outage arm requires at least one key assigned to group 0. With two
equal initial groups, an even first digest byte selects group 0. An
unaffected-only corpus is refused before a working directory is created.
For a one-item check, use `owner-down singletons 1 1 1`.

The launcher captures owner 19101's catalog pin, sends SIGKILL and reaps
the owner before the wave. The load audit and a separate status call must
report one repair ticket per offered key in that owner's group. Every
offered item must still be acknowledged, cataloged and read through the
opposite router. The load driver exits 1 with `load.passed=false` because
its healthy verdict requires zero debt.

A measured refusal or incomplete proof exits 1 and goes to cleanup before
owner rejoin. The recovery check covers an entirely acknowledged outage
wave.

The launcher can exit 0 after reopening the same owner volume on the same
port in strict mode and observing zero debt within 60 seconds of starting
reopen. It then invokes `quorum-load verify-restored-owner PORT PIN FIRST
COUNT` on that owner. One batch at a time, the direct readback uses the
original pin and checks every affected digest, size and exact payload.
A separate 30-second limit bounds this check. `restored_owner` in the
outer report lists each verified ID once and includes the logical byte
count. The readback runs outside both the load timings and
`convergence_seconds`. Full pinned health and the exact catalog audit
after data-plane shutdown still have to pass.

## Evidence and cleanup

The outer `forge-quorum-pressure-v1` report embeds the original load JSON
under `load` and records `load_exit` and `load_signal`. The run directory
also preserves `load.out`, `load.err`, the health and status samples, final
inventory pages, direct owner receipt and child logs. Pin mismatch, a missing receipt, a
refusal, a deadline or failed cleanup makes the outer verdict fail.
An unsuccessful arm still attempts cleanup. A failure before a valid
load report may leave `load` null. Setup failures
can exit before emitting the outer report.

The run budget is 300 seconds plus bounded cleanup. SIGINT and SIGTERM
initiate teardown. Normal completion sends SIGKILL and reaps the
routers and owners before the catalog audit, then sends SIGKILL and reaps
the voters. This exercises abrupt termination. Error cleanup signals and polls
tracked process groups with up to five seconds per stop. Preserve the
directory and logs for diagnosis. If cleanup reports a surviving process,
dispose of the guest before starting another arm. Repeat with a new root.

This checks loopback process loss, routed bytes during the outage,
repair-debt convergence, direct proof at the restored owner and exact
catalog membership. Confirming individual ticket rows, auditing all three
replicas after a full cold restart, orderly drain, power-loss recovery,
Bazel action replay and independent-host behavior require separate checks.
