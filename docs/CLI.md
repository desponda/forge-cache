# Native maintenance and cluster CLI

These commands target the Rust service binary built from `native/service/`. Use trusted local paths and stop the relevant owners and router before offline store maintenance or weighted growth. Live operations contact enrolled owners over loopback. See [repair status](REPAIR_STATUS.md) and [live estimates](ESTIMATE.md).

## Spread receipt writes across eight counters

For an isolated standard-owner trial with fresh voters, use a distinct
bootstrap file. Start the [three voters and storage owners](QUORUM.md#start-a-disposable-cluster)
first. Choose one initializer. The commands below assume that the
initial placement has one owner group.

```sh
service=native/service/target/release/forge-service
CONFIG=/srv/forge/catalog-striped
"$service" quorum-init-striped "$CONFIG" 2379,2381,2383 19101,19102,19103
"$service" quorum-status "$CONFIG"
"$service" quorum-router "$CONFIG" 19000
```

Require eight entries in `receipt_lanes` and zero objects before the
first upload. Each starts with a limit of 8,192 receipts. This changes
metadata contention and retains the existing storage layout. It leaves
the default three copies and the aggregate 65,536 receipt limit intact.
See [striped accounting](decisions/0036-striped-receipts.md) for
acknowledgements, compatibility and rollback.

## Shared catalogs for large files

The large quorum profile is a separate immutable bootstrap format for one or
two triples of dedicated large owners. Start all three etcd voters and every
owner before initialization. Owners in this profile run with
`FORGE_LARGE_BLOBS=1` and `FORGE_LARGE_INVENTORY=1`. Pass each
comma-separated triple as one argument, with loopback ports distinct across
voters and owners:

```sh
service=native/service/target/release/forge-service
CONFIG=/srv/forge/catalog-large.json
VOTERS=19101,19102,19103
GROUP1=19201,19202,19203
FORGE_MIRROR_ACKS=2 "$service" quorum-init-large "$CONFIG" "$VOTERS" "$GROUP1"
```

An optional second owner group is a further comma-separated argument. The
command accepts only one or two groups and requires `FORGE_MIRROR_ACKS=2`.
With the default three acknowledgements or an invalid group count, stderr
includes
`quorum-init-large requires FORGE_MIRROR_ACKS=2 and one or two owner groups`.
Invalid acknowledgement values fail policy validation. Initialization
creates no listener and prints no stdout. Keep this bootstrap with its
catalog. The standard `quorum-init` format and owner roster cannot be mixed
with the large profile. [Add a storage group](QUORUM_GROWTH.md#large-quorum-append)
only after upgrading all routers and coordinators to support large append.
Replacement-capable binaries also support [large owner replacement and
rebuild](QUORUM_REPLACE.md#replace-a-large-owner). Every router, pool worker
and coordinator must understand large v2 route records before the first
replacement. Keep the original bootstrap.

Serve the existing large bootstrap with either a single router or a two-worker
Linux pool. Each standalone router needs its own existing, empty, canonical
absolute scratch directory. A pool needs an existing private absolute scratch
parent with separate private `worker-0` and `worker-1` directories; the path
must have no symlink components or `..`. Scratch must support `O_TMPFILE` and
read-only reopen through `/proc/self/fd`; keep it separate from the catalog
bootstrap and owner stores.

```sh
ROUTER_SCRATCH=/srv/forge/router-0-spool
FORGE_MIRROR_ACKS=2 FORGE_CLUSTER_SPOOL_DIR="$ROUTER_SCRATCH" \
  "$service" quorum-router "$CONFIG" 19301

POOL_SCRATCH=/srv/forge/pool-spool
FORGE_MIRROR_ACKS=2 FORGE_CLUSTER_SPOOL_DIR="$POOL_SCRATCH" \
  "$service" quorum-pool "$CONFIG" 19302
```

For a large quorum catalog, both serving forms require `FORGE_MIRROR_ACKS=2`
and `FORGE_CLUSTER_SPOOL_DIR`. The pool assigns one scratch lease to each
worker. The configured port must be nonzero and separate from voter and owner
ports. Standard quorum routers and pools reject `FORGE_CLUSTER_SPOOL_DIR`;
large quorum routers reject startup without it. Large quorum serving accepts
`FORGE_LOCAL_VERIFY=1` for action lookup file proofs after every dedicated
owner has the verifier enabled.
[Verifier settings](NATIVE_CONFIG.md#quorum-lab)

### Coordinator scratch for large append and rebuild

On a compatible binary, `quorum-grow`, `quorum-resume`, `quorum-replace`
and `quorum-rebuild` require `FORGE_CLUSTER_SPOOL_DIR` for a large
catalog. Give the coordinator its own existing, empty, canonical absolute
directory separate from serving scratch and owner stores. The exclusive
lease allows one anonymous file of up to 128 MiB. Keep the variable unset
for inspection, `quorum-prepare` and `quorum-abort`. See the
[growth](QUORUM_GROWTH.md#large-quorum-append) and
[replacement](QUORUM_REPLACE.md#replace-a-large-owner) procedures.

All four coordinators validate the enrolled acknowledgement policy and
bootstrap before opening scratch. For replace and rebuild, the command
also validates the copy rate before reading the bootstrap. Large recovery
and append coordinators require `FORGE_MIRROR_ACKS=2` and
`FORGE_LOCAL_VERIFY` unset or `0`. A missing scratch setting reports
`large quorum routers and copy workers require FORGE_CLUSTER_SPOOL_DIR`.
A directory with entries or a noncanonical or relative path reports
`large quorum scratch requires an empty absolute scratch directory`;
filesystem failures can return an I/O error.

Standard catalogs reject the setting on those copy commands with
`standard quorum commands do not use FORGE_CLUSTER_SPOOL_DIR`. Unsupported
commands with the variable set fail before bootstrap validation with
`FORGE_CLUSTER_SPOOL_DIR requires cluster, local-cluster, a large quorum router or a large quorum copy worker`.

## Offline owner maintenance

Run maintenance against an existing owner directory, using the same `FORGE_MAX_BYTES`, `FORGE_MAX_OBJECTS` and `FORGE_MAX_PARTS` values that were used to open it:

```sh
service=native/service/target/release/forge-service
"$service" maintenance preview "$OWNER_DIR" "$SHA256"
"$service" maintenance evict "$OWNER_DIR" "$SHA256"
"$service" maintenance trim "$OWNER_DIR"
"$service" maintenance compact "$OWNER_DIR"
```

`preview` performs the ownership audit and prints a plan without removing data. It can still open the index and allow its recovery logic to run. `evict` removes one CAS manifest and its exclusive chunks and invalidates dependent action results in one metadata commit. It can truncate an unreferenced tail. Repeating eviction reports `evicted=0`. `trim` audits and truncates only an unpublished suffix. `compact` audits and moves live chunks into bounded interior gaps, then reports moved and reclaimed logical segment bytes. Reopen and verify the retained objects after an interrupted or failed maintenance operation. These byte counts are file-layout results, not device write counts.

## Cluster membership and bounded work

`inspect-cluster ACTION_DIR` reports the committed membership generation, ordered owner triples, weights and bucket counts. `plan-growth ACTION_DIR WEIGHT` previews the next placement generation; weight is 1 through 256. `grow ACTION_DIR WEIGHT P1,P2,P3 OLD_DIRS... NEW1 NEW2 NEW3` adds one weighted triple while the router and all owners are stopped. Supply every current owner directory in membership order, followed by three empty target directories. Growth publishes membership only after the migration and target checks complete. Keep all old and new directories after an error until the state has been inspected and reopened.

`reconcile ACTION_DIR GENERATION GROUP MAX_ROWS CURSOR` walks the selected current group and repairs missing replicas. `MAX_ROWS` is 1 through 128. Start with `start`, then preserve each returned `next_cursor`; `done` ends the walk. The cursor is bound to its membership generation and group. After membership changes, restart from `start` rather than replaying an old cursor. Reconciliation is a paced live sweep, not a consistent inventory snapshot.

After weighted growth, `reclaim preview|apply ACTION_DIR GENERATION SOURCE_PORT MAX_VICTIMS CURSOR OWNER_DIRS...` inspects or removes historical off-shard copies. `MAX_VICTIMS` is 1 through 8. Pass all current owner directories in membership order, including the source, and use `start` for a new pass. Continue an apply pass with its returned cursor; a generation or membership change makes a saved cursor stale. Preview and apply both verify current replicas. A failed apply can follow earlier committed removals, so retry with the input cursor supplied to the failed invocation after resolving the error.

## Executable contract check

On Linux, build the binary and run the Rust contract fixture:

```sh
cargo build --locked --release --manifest-path native/service/Cargo.toml
cargo run --locked --manifest-path native/service/Cargo.toml --example forge-verify -- \
  native-cli native/service/target/release/forge-service
```

The fixture uses only temporary synthetic stores and loopback services. A parent watchdog enforces a 180-second deadline on the isolated worker and its service processes. Commands, readiness and exit waits retain shorter limits. Each gRPC call has five seconds for headers, body and trailers. It checks the command usage, rejected arguments and budgets, membership generation and cursor behavior, repeated maintenance operations, and retained blob contents after eviction, compaction, trimming and reopen. It does not replace the REAPI wire, crash-recovery or production gates in [verification](VERIFICATION.md) and [production requirements](PRODUCTION.md).
