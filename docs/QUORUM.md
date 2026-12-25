# Shared metadata with three voters

Two or more router processes can use one pinned configuration to serve the
same immutable CAS receipts and mutable action results. A router can be
restarted with its original configuration without moving its own volume.
This opt-in profile tests **router and metadata recovery** in an isolated
Linux lab. The normal build connects to loopback services only. Do not
expose the experimental catalog or issue writes directly to its members.

## Choose one authority

| Requirement | Shared catalog | Local action store |
| --- | --- | --- |
| Concurrent independent action writers | Conditional transactions through a common quorum | One publishing authority |
| Restart a router | Start another with the same configuration and route clients to it | Recover the local action volume |
| One metadata voter unavailable | Remaining majority can serve after any election | No external voters |
| One storage owner unavailable | Existing data can be read, new data needs all three copies | [Two-ack recovery](CLUSTER_PRESSURE.md) is available with a durable repair queue |
| Expand without stopping writes | Fixed generation 1 only | [Online expansion](LIVE_GROWTH.md) with a strict local authority |
| Placement | One, two, four or eight ordered triples | See [cluster operation](NATIVE_CONFIG.md) |

These profiles have separate catalogs. Keep their storage and configuration
separate. There is no import, dual-authority handoff, automatic client
failover, or live placement change for the quorum profile. A single router
address is still a single point of interruption for clients using it.

## Start a disposable cluster

Use a private, dedicated three-voter etcd v3 cluster. The measured version
is 3.7.5. All three voters need persistent, independent directories. Assign
distinct client and peer ports. Start three fresh standard owners with one
private store each. Use a separate working directory for the configuration.
Only initialize against the intended empty catalog, with every peer up.
For a complete self-contained setup use the drill below. Given running
voters on 2379, 2381 and 2383 and owners on 19101 through 19103, the
equivalent Forge commands in separate processes are

```sh
"$FORGE" quorum-init "$CONFIG" 2379,2381,2383 19101,19102,19103
"$FORGE" quorum-router "$CONFIG" 19000
"$FORGE" quorum-router "$CONFIG" 19001
```

Use a new regular-file path in an existing private directory. Initialization
requires the same three voting members at every voter endpoint and records
the cluster ID, ordered member IDs and distinct persisted owner identities.
The catalog transaction precedes the local file sync. If the file is missing
after an interrupted initialization, repeat with exactly the same identities
and port order. Preserve any partial file for diagnosis. Never replace an
existing file during enrollment. Verify the catalog against the surviving
configuration before redirecting clients. A new empty owner on the same port
is a different member. Use strict reopen on the owner processes.

Startup verifies the saved configuration and current voting membership.
The printed router address confirms a bound listener. Check owner readiness
with real reads and writes before sending traffic. Use the
[configuration reference](NATIVE_CONFIG.md) for accepted settings. Only the
isolated [seven-guest fixture](../test/guest/quorum/GUEST.md) uses the
`guest-lab` feature and fixed private links. Keep that build inside the lab.

## Publication and limits

* A nonempty object becomes visible when the router commits a receipt for
  the exact digest and size after all three owners acknowledge it. The empty
  object is implicit. Directly reading a private owner can reveal an
  uncommitted copy. Routed presence, reads, completion queries and action
  dependencies cannot use it. Receipts alone do not prove current storage
  health. A completion query also checks all three owners.
* Each preflight reads up to 64 distinct keys per linearizable transaction.
  A large request can observe different committed revisions across pages.
  An existing immutable receipt needs no second catalog read for publication.
  Both write APIs still resend the payload and require owner replies, so
  retrying can restore a missing copy. An already published duplicate can
  complete if quorum is lost after preflight. A new receipt requires a commit.
* A publication page contains at most 60 new receipts. A fresh snapshot
  checks the quota and current receipts after owner I/O. The transaction
  compares configuration bytes and origin, the usage revision and individual
  key versions. Conflicts permit up to eight attempts per page. Earlier
  committed pages survive a later conflict. The router rechecks visibility
  on definite contention or quota refusal. A lost mutation response is
  ambiguous. Never infer absence from a timeout. Recheck visibility through
  a healthy router before deciding which immutable data to retry.
* An action publication verifies the referenced CAS objects first. The action
  and accounting update commit together. Concurrent updates to one key can
  both succeed in order. Read the authoritative result after an ambiguous
  response. Blind replay could overwrite a newer result.
* Per router, the catalog admits four simultaneous metadata transactions.
  The per-endpoint attempt budget is 1.8 seconds. Read-only requests can try
  another pinned endpoint on unavailability. Mutations receive no automatic
  transport replay. Latency across all pages and retries can be longer.
* Fixed live limits are 65,536 blob receipts, 16,384 actions, 1 MiB per
  encoded action and 64 MiB of total action payload. Owners keep the
  16 MiB standard object limit and their own byte, object and part quotas.
  Account separately for etcd history, log files, snapshots, indexes and
  physical bytes left by incomplete writes. The catalog has no reclamation
  protocol. Stop adding data before either tier fills.

## Reproduce

Run in a disposable Linux environment with procfs, loopback and a private
temporary volume. Set `ETCD` and `ETCDCTL` to the local 3.7.5 executable paths.
Use the locked dependency cache and the default Cargo target directory.

```sh
cd native/service
cargo test --locked --offline --test catalog_presence --test quorum_contract
cargo test --locked --offline --features guest-lab --test quorum_cli_lab
cargo test --locked --offline --example quorum-load --example quorum-probe \
  --example quorum-audit --example quorum-guests --example quorum-drill
cargo build --locked --offline --release --bin forge-service \
  --example quorum-drill --example quorum-probe
target/release/examples/quorum-drill "$ETCD" "$ETCDCTL" \
  target/release/forge-service target/release/examples/quorum-probe --cold-recovery
cd ../..
sh test/guest/quorum/test-restart.sh
sh test/guest/quorum/test-voter.sh
```

See the [process drill](../native/service/examples/quorum-drill/README.md),
[wire probe](../native/service/examples/quorum-probe/README.md),
[independent catalog audit](../native/service/examples/quorum-audit/README.md)
and [two-router workload](../native/service/examples/quorum-load/README.md).
For the volume trial, use the [guest boot contract](../test/guest/quorum/GUEST.md),
[voter restart sequence](../test/guest/quorum/voters.md) and
[saved receipt verifier](../native/service/examples/quorum-guests/README.md).
The host supplies the isolated VM launcher, network switches and disk images.
The scripts do not provision hosts or cloud infrastructure.

## Evidence and remaining risks

The Linux ARM64 run at `a43dae6` used two router processes on one guest,
three owner guests and three voter guests. All seven rebooted on their own
volumes. The reader accepted 14 distinct boots and 21 direct owner probe
receipts. One voter and one router could be restarted. Losing two voters
prevented publication of four fresh records. All 24 prior records remained
readable after restart and through single-owner loss. New writes without
the third owner were refused. The companions on two stores remained
invisible through the routers.

The cold catalog contained 72 blob receipts and 24 actions at revision 98.
Both routers and the separate catalog audit agreed on all eight concurrent
action outcomes. The resulting catalog held 144 receipts, 32 actions and
7,494 action bytes at revision 194. The two private networks reported
140,683 and 50,628 packets in the first boot and 79,076 and 40,754 after
reboot, with zero drops and retries. Timing and network counters depend on
the launcher. All guests shared one host.

In the independent owner restoration test at `399a2ae`, the fixture evicted
and reopened one copy separately for each API. Both retries restored exact
bytes on all three owners with one metadata lookup and no revision change.
The earlier batch path needed two lookups. This saves an RPC for that test
case. No throughput claim follows from the count. The lost-reply fixture
also takes one voter down after preflight, applies a new receipt on another
and discards the reply. The original router returns unavailability. A new
router reads the exact bytes and a subsequent retry leaves the revision,
usage and single receipt unchanged.

The next gates are simultaneous owner and voter failure, publication under
sustained contention, catalog pressure and recovery, measured metadata cost,
live membership changes and physical host failure. In particular the single
usage row serializes unrelated commits. Measure its impact before increasing
the fixed quotas. See the [decision record](decisions/0018-shared-catalog.md)
and [production gates](PRODUCTION.md).
