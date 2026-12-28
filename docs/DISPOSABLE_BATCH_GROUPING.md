# Disposable CAS batch grouping

A one-copy edge groups each BatchReadBlobs, FindMissingBlobs or
BatchUpdateBlobs round by destination. It dispatches owners in ascending
slot order and keeps positions in encounter order within each owner.
Replies remain in request order. A fallback round groups only eligible
misses from the previous round. Validation, admission and deadlines
apply as before.

Through eight owners, the original serving limit, the edge uses
direct indexing. The edge allocates the dense table only after seeing the
first position that needs owner dispatch. Above eight, [rolling fleets](OWNER_ROTATION.md#add-capacity)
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

### Compare resolved and mixed dispatch

This standalone pair imports the grouping source from public main at
`d9738b79ac13d65126d611ea3f59b0245e004814` and from the checkout under test.
Run from the repository root with the Rust toolchain used for both arms.
Record `rustc -Vv` with the results.

```sh
set -eu
src=native/service/src/frontend/cluster/disposable/cas
scratch=$(mktemp -d)
git show d9738b79ac13d65126d611ea3f59b0245e004814:"$src/groups.rs" > "$scratch/groups-base.rs"
cp "$src/groups.rs" "$scratch/groups-candidate.rs"
cp "$src/groups_pair.rs" "$scratch/"
rustc --edition 2024 --test "$scratch/groups_pair.rs" -o "$scratch/groups-test"
"$scratch/groups-test"
rustc --edition 2024 -O "$scratch/groups_pair.rs" -o "$scratch/groups-pair"
"$scratch/groups-pair" > "$scratch/groups-pair.csv"
```

The pair checks dispatch against an independent owner scan before timing.
It alternates execution order for eight pairs per case and includes
all-resolved, one-miss and all-miss cases. Retain every row and divide
each elapsed time by the iteration count. This measures grouping and
iteration over synthetic positions. The
[paired Linux hot-read trial](DISPOSABLE_RAM.md#paired-hot-read-trial)
is still needed to measure service latency.
