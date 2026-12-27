# Disposable CAS batch grouping

A one-copy edge groups each BatchReadBlobs, FindMissingBlobs or
BatchUpdateBlobs round by destination. It dispatches owners in ascending
slot order and keeps positions in encounter order within each owner.
Replies remain in request order. A fallback round groups only eligible
misses from the previous round. Validation, admission and deadlines
apply as before.

Through eight owners, the original serving limit, the edge uses
direct indexing. Above eight, [rolling fleets](OWNER_ROTATION.md#add-capacity)
can reach 1,024 slots. A single destination needs one group. A sparse batch
uses an ordered map. At sufficient observed density, direct indexing
avoids a map lookup for the remaining items. The dense allocation is
at most eight slots per observed destination on this path. A request
with many positions for the same owner cannot trigger that allocation.

## Verify

Run on Linux with locked dependencies cached.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --bin forge-service -- disposable::cas::
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test disposable_edges -- rolling_ large_rolling
```

The unit oracle groups independently by scanning each possible owner.
It checks empty, sparse and dense inputs through 4,096 positions, plus
dispatch order across fallback rounds and promotion. The process tests
exercise supported routing and pin checks, historical homes, owner
outage, recovery and staged writes.

## Measure local grouping

Run the optimized standalone harness on Linux. It compares the previous
dense allocation and full scan with the current grouping helper using
the same destinations, entry order and group consumption. Each case
alternates which arm runs first. CSV times are totals in nanoseconds
for the given number of iterations. Keep every pair and divide by
iterations before comparing.

```sh
scratch=$(mktemp -d)
rustc --edition 2024 -O \
  native/service/src/frontend/cluster/disposable/cas/groups_cost.rs \
  -o "$scratch/groups-cost"
"$scratch/groups-cost" > "$scratch/groups.csv"
```

This isolates grouping and iteration. It excludes placement lookup,
hashing request bytes, owner RPCs, verification and disk activity.
All widths in this microbenchmark are synthetic. They do not exercise
additional service members or measure build throughput.
