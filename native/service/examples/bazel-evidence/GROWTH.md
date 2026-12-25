# Offline and live growth evidence for the Rust Bazel fixture

## Run the fixture

Use Linux, cached Cargo dependencies and a standalone Bazel 7.6.1 binary in
an environment with only loopback network access. From the repository root,
set `BAZEL` to the binary's path and build the two executables.

```sh
CARGO_BUILD_JOBS=1 cargo build --offline --locked --release \
  --manifest-path native/service/Cargo.toml --bin forge-service --example bazel-evidence
replay=native/service/target/release/examples/bazel-evidence
service=native/service/target/release/forge-service
"$replay" run "$service" "$BAZEL" --weighted-growth --jobs=3
"$replay" run "$service" "$BAZEL" --live-growth --jobs=3
"$replay" run "$service" "$BAZEL" --live-growth --jobs=1
```

Omitting `--jobs` selects three Bazel jobs. The one-job control also limits
Bazel to one remote connection per build. Select one growth mode per
run. The runner creates its own private scratch root and supervises the services. The
[runner guide](README.md) describes phase logs, diagnostics and cleanup.

## Expected sequence

1. Start two triples and warm the same six outputs through the router.
   Each build uses a fresh Bazel output base. The cold build executes six
   actions locally and the warm build reports six remote hits.
2. Append a weight-two third triple. With `--weighted-growth`, the initial
   strict three-ack router and six owners stop for the offline `grow`.
   The runner starts all nine owners and a two-ack router after inspection.
   With `--live-growth`, the router uses two acknowledgements from startup
   and all nine owners enable the migration inventory RPC. The original
   router and six owners stay running while the runner adds three empty
   owners and calls `grow-live actions 1 2 P1,P2,P3` between Bazel builds.
   A separate ByteStream canary reads the cold `admin.bundle` before the
   append and immediately after activation on the same router connection.
   Both modes check the committed order, weights and
   bucket counts with `inspect-cluster`. Live growth also checks its copy
   and action audit counts. Each maintenance command has a
   30-second deadline.
3. Stop owner 6, the first member of the incoming triple. Owners 7 and 8
   expose dashboards. In live mode the same canary reads the moved bundle
   again before the Bazel counter samples. The first degraded build
   must hit all six actions, with aggregate read evidence on those owners. An admin edit must
   execute exactly two actions, then a fresh build must hit all six.
4. Reopen owner 6 at its previous gRPC endpoint and poll its dashboard.
   Before another Bazel build, the same inventory snapshot must contain
   both edited CAS digests at their exact sizes. The runner then reads
   both payloads directly with the member ID captured before the owner
   stopped. The next build must hit all six actions with the router still
   running.
5. In live mode only, stop the entire fleet and strictly reopen the
   existing stores and router. Use the original owner and router ports,
   the three committed triples, two-ack policy and the same dashboard
   ports on owners 6 through 8. Repeat the two pinned reads after owner
   startup and before starting the router. Its repair worker cannot run
   during that check. Require six hits in the final build.

| Bazel phase | Remote hits | Local executions |
| --- | ---: | ---: |
| `growth-cold` | 0 | 6 |
| `growth-warm` | 6 | 0 |
| `growth-degraded-warm` | 6 | 0 |
| `growth-degraded-edit` | 4 | 2 |
| `growth-degraded-edited-warm` | 6 | 0 |
| `growth-restarted-warm` | 6 | 0 |
| `growth-reopened-warm` (live only) | 6 | 0 |

Each phase verifies all six output files against the fixture inputs.
The live canary's connector supplies a single socket. Each checkpoint
must read the expected payload length and SHA-256 without reconnecting.
The canary spans activation, and its reads occur between the maintenance
command and Bazel phases. The last live phase exercises process reopen
on the same filesystem. Repair backlog clearance, power loss,
independent host failure and foreground traffic overlapping copying and
cutover require separate trials.

## Evidence checks

`growth.rs` validates observations collected by a runner. It uses the existing
`evidence::verify` for execution logs, output paths and expected bytes. It opens
no sockets and starts no child processes.

| Input | Expected evidence |
| --- | --- |
| `Phase::verify` after each successful Bazel build | Exact hits and local executions in the phase table. The degraded edit executes only the admin bundle and index. Use fresh output bases and logs. |
| `Layout::verify_growth` with successful command output | `grow` reports at least two moved objects. `inspect-cluster` reports generation 2 and the three ordered triples with weights 1, 1, 2 and 16,384, 16,384, 32,768 buckets. |
| `Layout::verify_live_growth` with successful command output | Same placement evidence. The live report names generation 2 and six audited actions, includes at least two moved objects and four stationary objects in the inventory, and reports exactly three writes per moved object. It checks the logical byte total against the two known moved bundles and the size bounds on additional objects. |
| `Owner::check` after activation | All three incoming owners must serve the cold admin and isolated bundles directly on pinned connections before any owner stops. Live mode captures the pins before activation. |
| `Canary::check` on the original router channel | Exact size and SHA-256 of the moved admin bundle before growth, after activation and during the new-owner outage. These reads exercise one client connection across phases. Isolate the outage read between two scrapes. Require exactly one new ByteStream origin and no batch hits or bytes on the two surviving targets combined. |
| `Layout::verify_running` with a freshly observed registry | The initial six owners and router, no services while stopped for growth, all nine owners and router after growth or restart, and only owner 6 absent during degraded replay. Each live service announces its assigned loopback port. |
| `verify_replay_reads` with two pairs of metrics captures | Captures surround the first degraded warm phase on incoming owners 7 and 8. Require per-owner counter monotonicity, two ByteStream origins for validation, and enough additional origins or verified batch hits and bytes to cover both downloads. The counters describe aggregate activity. |
| `edited_outputs` with the verified cold and degraded-edit reports | Both edited artifacts have distinct digests absent from all six seeded outputs. Use their verified sizes and digests as the repair expectation. |
| `RepairInventory` started after owner 6 restarts | Poll the returning owner's own dashboard before the restarted warm build. Feed each requested path, HTTP status, bounded response body and monotonic reception time to the validator. A single completed inventory snapshot must contain both exact CAS rows. |
| `Owner::check` after the inventory witness | A fresh direct connection to owner 6 must advertise the captured member ID and return both edited CAS blobs with exact sizes, digests and clean completion. Live mode repeats this after strict owner reopen with the router still stopped. |

`RepairInventory::request` supplies the URL-encoded path and a request budget
of up to five seconds within the 15-second repair deadline. Follow
`NextPage` in the same attempt. On `Retry`, wait briefly before starting
again at the first page. The validator discards the attempt on HTTP 503,
on HTTP 410 after a cursor has been issued, or when a complete snapshot
lacks a required CAS row. It refuses snapshot changes, duplicate digests,
invalid cursors, wrong sizes, and other HTTP failures. It accepts at most
eight pages per attempt and 64 KiB per response. The HTTP reader must also
enforce the byte and time bounds while receiving the response.

The runner still owns the port reservations, startup and exit checks,
placement command exit status, deadlines and cleanup. It must refresh
process observations rather than reuse old addresses, and identify scrapes
by the owner that actually served them. The inventory check establishes
committed metadata and the subsequent pinned reads verify the two
repaired payloads. The degraded warm metrics describe aggregate
activity on the surviving new owners. The independent checks before
the outage read both original moved bundles on every destination.

## Offline tests

Run the tests from the repository root on Linux with the locked dependencies cached.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml --example bazel-evidence growth::tests
```

The tests use literal action evidence and synthetic metrics and inventory
pages. The [Bazel growth guide](../../../../docs/BAZEL_GROWTH.md) gives
the fixture's expected placement and lower-level replica checks. See
the [storage cost replay](COST.md) for the separate single-owner workload.
