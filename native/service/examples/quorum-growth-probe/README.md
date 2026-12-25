# Quorum growth probe

The probe generates one deterministic 131,072-byte (128 KiB) CAS blob per
`guest-load-v1` ID. Its ActionResult references that blob as `out/ID.bin`.
Use it with two running routers and one original triple plus one appended
triple. The probe sends REAPI requests. The lab operator controls enrollment,
growth, restarts and the independent catalog snapshots.

Build the probe from the repository root on Linux.

```sh
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml \
  --example quorum-growth-probe
probe=native/service/target/release/examples/quorum-growth-probe
```

| Command arguments | Checks |
| --- | --- |
| `seed ROUTER_A_PORT ROUTER_B_PORT FIRST COUNT` | Requires all cohort blobs to be missing on both routers. Writes CAS then ActionCache through A for even IDs and B for odd IDs. Checks exact CAS bytes, complete upload status and the ActionResult on both routers. |
| `verify ROUTER_A_PORT ROUTER_B_PORT FIRST COUNT` | Repeats the routed checks on both routers without writes. |
| `traffic ROUTER_A_PORT ROUTER_B_PORT FIRST COUNT` | Requires a fresh blob cohort on both routers. Uses the same writer as `seed` and checks each completed write on the opposite router. Flushes two per-ID JSONL events and one final summary. |
| `direct OLD_PORTS NEW_PORTS WEIGHT FIRST COUNT` | Takes two ordered comma-separated triples. Recomputes placement for weights `[1, WEIGHT]` and verifies exact CAS bytes on all three owners of each key's current group. |
| `guest-direct WEIGHT FIRST COUNT` | Runs the same direct check from the isolated guest gateway. Build the example with `--features guest-lab`. The fixed owner triples are `19101,19102,19103` and `19104,19105,19106`. Each connection binds its paired gateway address. |

`FIRST` is an unsigned decimal ID. `COUNT` is 1 through 4,096, and the
inclusive final ID must fit in a `u64`. `WEIGHT` is 1 through 256. Router
ports must be distinct and all six direct ports must be distinct. Ports
are nonzero. All modes except `guest-direct` use IPv4 loopback. Preflight
checks at most 32 digests per request. The probe retains one cohort payload
at a time plus bounded RPC replies and the fixed placement table.

## Fixed weight-one drill

Run these commands at their named stages. The [local runner](../../../../test/guest/quorum-growth/run.sh)
establishes the growth overlap, captures the catalog revision and checks the
receipts. Starting traffic alone supplies no proof that placement was still
pending when a request completed.

```sh
# Before prepare
"$probe" seed 19000 19001 0 160 > seed.jsonl
# While growth is running
"$probe" traffic 19000 19001 160 95 > traffic.jsonl
# After placement commits
"$probe" traffic 19000 19001 255 1 > after.jsonl
# On the committed layout and again after both routers reopen
"$probe" verify 19000 19001 0 256 > verify.jsonl
# With the committed owners serving on loopback
"$probe" direct 19101,19102,19103 19104,19105,19106 1 0 160 > direct-seed.jsonl
"$probe" direct 19101,19102,19103 19104,19105,19106 1 160 95 > direct-traffic.jsonl
"$probe" direct 19101,19102,19103 19104,19105,19106 1 255 1 > direct-after.jsonl
```

In the guest lab, substitute `"$probe" guest-direct 1 FIRST COUNT` for
each direct invocation. Use a different evidence file for each verification
pass. Success requires exit zero and a terminal `event:"summary"` row with
`passed:true` and schema `forge-quorum-growth-probe-v1`.

| Cohort | IDs | Routed JSONL rows | Verified routes | Routed payload bytes | Direct moved items | Verified copies | Direct payload bytes |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Seed | 0–159 | 1 | 320 | 41,943,040 | 84 | 480 | 62,914,560 |
| Overlapping traffic | 160–254 | 191 | 95 | 12,451,840 | 43 | 285 | 37,355,520 |
| Post-commit traffic | 255 | 3 | 1 | 131,072 | 1 | 3 | 393,216 |

Each full `verify` emits one row for 256 items, 512 verified routes and
67,108,864 verified bytes. Each direct invocation emits one row. Its
`moved_items` counts assignments to the incoming group, including writes
made after prepare or commit. `verified_bytes` is logical CAS payload summed
across verified routes or copies. Action bytes, protocol overhead and
physical I/O are outside that counter.

## Bind each direct receipt to the catalog

The direct probe learns each owner's `x-forge-static-replica-v1` value
through `GetCapabilities`, requires six distinct identities and sends
the learned pin on every read. This detects service replacement that
disagrees with the observed pin. The expected identities come from the
control plane.

1. Read the single `/forge/v1/config` key with a linearizable lookup
   against the lab's enrolled catalog. Save its value and modification
   revision. Validate the route record against the original bootstrap
   configuration and the expected generation, port order and weight.
2. Compare `old_ports` and `new_ports`, and all six entries in
   `old_owner_ids` and `new_owner_ids`, to the decoded control-plane
   roster in placement order. Reject any mismatch, including a permutation.
   For a committed scan, confirm that the configuration revision stayed
   fixed for the audit. For a prepared-route copy witness, use the pending
   roster and independently prove the route was still pending.
3. Check `first`, `last`, `count`, `weight`, `verified_items`,
   `verified_copies`, `verified_bytes` and `moved_items` against the
   planned cohort. Expect mode `direct` on loopback and `guest-direct` on
   the guest gateway. The runner's `snapshot_config`, `route_pins` and
   `direct_receipt` functions show how it captures, decodes and compares
   this evidence for the fixed loopback drill.

## Timing and scope

All `*_us` fields are integer microseconds on the probe's monotonic clock.
Summary `elapsed_us` covers connection setup and the workload through
verification, including freshness checks for write modes. Traffic event
timestamps are relative to that invocation's start. `cas_us` measures
write start through CAS acknowledgement, `action_us` measures CAS
acknowledgement through ActionCache acknowledgement, and `lookup_us`
measures that acknowledgement through opposite-router verification.
Use catalog revisions and the runner's event fence to establish overlap
across processes.

The probe bounds connection setup to 4 seconds, each RPC to 10 seconds
and the invocation to 600 seconds. Drain stdout throughout. A failed write
run can leave acknowledged earlier writes, so restart a write cohort only
with fresh IDs or fresh disposable stores. Direct scans cover current-group
CAS presence and bytes. Off-placement copies, catalog internals, ActionCache
durability in isolation, physical storage cost and independent host loss
require separate checks.
