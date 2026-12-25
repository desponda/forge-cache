# Native maintenance and cluster CLI

These commands target the Rust service binary built from `native/service/`. Use trusted local paths and stop the relevant owners and router before offline store maintenance or weighted growth. Live operations contact enrolled owners over loopback. See [repair status](REPAIR_STATUS.md) and [live estimates](ESTIMATE.md).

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
