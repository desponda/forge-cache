# Paired ActionCache lookup trial

Run this fixture in one disposable ARM64 Linux VM with 4 vCPUs, 4 GiB
RAM and at least 1 GiB of free private scratch, separate from build
artifacts. Reserve IPv4 loopback ports 19000–19001, 19101–19106,
19201–19203, 19301–19303 and 19401–19406. The script needs a POSIX shell,
coreutils (including `timeout -k`), awk and wget. It needs no mounted host
share, network access or elevated privileges. Use local etcd and etcdctl
3.7.5 binaries that match the guest architecture.

## Stage from a clean checkout

Run from the root of this repository. Set `LAB` to a new absolute path
in private scratch and `ETCD_BIN` to the absolute directory containing
the two trusted executables. Prepare the offline Rust cache and installed
`aarch64-unknown-linux-musl` target before isolating the VM. Use the same
Rust toolchain and target for both service builds and the driver.

```bash
(
  set -eu
  umask 077
  control=c63c5ce04c6fb5f873b1c4806219e8cba2d05e52
  candidate=$(git rev-parse HEAD)
  fixture=test/guest/action-lookup
  mkdir "$LAB"
  mkdir "$LAB/bin" "$LAB/scratch"
  git worktree add --detach "$LAB/control-source" "$control"
  export CARGO_INCREMENTAL=0
  export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_LINKER=rust-lld
  cargo build --offline --locked --release --jobs 1 --target aarch64-unknown-linux-musl \
    --manifest-path "$LAB/control-source/native/service/Cargo.toml" \
    --target-dir "$LAB/control-target" --bin forge-service
  cargo build --offline --locked --release --jobs 1 --target aarch64-unknown-linux-musl \
    --manifest-path native/service/Cargo.toml \
    --target-dir "$LAB/candidate-target" --bin forge-service --example quorum-load
  install -m 0555 "$LAB/control-target/aarch64-unknown-linux-musl/release/forge-service" \
    "$LAB/bin/forge-before"
  bin="$LAB/candidate-target/aarch64-unknown-linux-musl/release"
  install -m 0555 "$bin/forge-service" "$LAB/bin/forge-after"
  install -m 0555 "$bin/examples/quorum-load" "$ETCD_BIN/etcd" "$ETCD_BIN/etcdctl" "$LAB/bin/"
  install -m 0555 "$fixture/run.sh" "$LAB/bin/"
  install -m 0444 "$fixture/timing.awk" "$fixture/counters.awk" "$LAB/bin/"
  printf 'control %s\ncandidate %s\ndriver %s\n' "$control" "$candidate" "$candidate" >"$LAB/bin/SOURCE"
  (cd "$LAB/bin" && sha256sum forge-before forge-after quorum-load etcd etcdctl >SHA256SUMS)
)
```

The runner resolves inputs beside its script. Keep the staged directory
private and preserve `SOURCE` and `SHA256SUMS` with the trial. The source
record comes from the staging commands and the manifest ties the run to
the selected binaries. The runner also records `FIXTURE.sha256` for its
script and acceptance helpers.

## Run and verify

Run once with a fresh output path in the disposable Linux guest.

```bash
(
  set -euC
  timeout -k 5 480 sh "$LAB/bin/run.sh" "$LAB/scratch" >"$LAB/action-pair.log" 2>&1
)
```

The two candidate runs sit between two control runs in a fixed ABBA
sequence. Each arm starts fresh stores, three voters and two
routers on the same loopback roster. Owners have 32 MiB payload,
4,096-object and 8,192-part caps. The two-ack policy and two Tokio
workers per process are fixed, and router RAM and owner-local
verification are off. The script gives each arm up to 110 seconds of
work, the driver up to 72 seconds and the run 468 seconds including
normal shutdown. Voters and other children have up to ten
seconds to stop on TERM. Forced cleanup fails the arm. The outer
watchdog bounds a stalled run.

Require exit zero and `ACTION_PAIR_COMPLETE arms=4`. Expect one timing,
counter, raw driver receipt and final catalog status per arm, in that
order. The fixture verifies the hashes, six healthy pinned owners, exact
workload and result identities, the missing-dependency refusal and
readbacks. Each completed arm retains the original bootstrap and
placement revision and ends with 22 objects, one action and zero debt.
`ACTION_PAIR_DIRECTORY` identifies the private scratch records,
including all six raw owner scrapes at each edge. Preserve the log and
scratch records from a failure and stage a new run. An incomplete arm
invalidates the comparison.

## Read the evidence

Every arm runs `quorum-load action-hits 19000 19001 --split-22` using
the same driver. The action has 24 references to 22 distinct 4 KiB blobs,
split 17 and 5 across the groups. The first successful lookup is one
of four warm-up calls. The 32 subsequent successful samples determine
p50, p95 and p99 by nearest rank, using sorted entries 16, 31 and 32.
The runner independently checks these indices and reports the first
lookup separately. Compare candidate arm 02 to control arm 01 and
candidate arm 03 to control arm 04. Keep each arm's samples and report
the pairs before aggregating.

Subtract each pre-run owner counter from its post-run value and sum by
group. The counter check includes setup, readbacks and all 36 action
lookups. It requires the exact expected change from 22 owner ByteStream
reads per hit to three BatchReadBlobs calls per hit. Owner batch bytes
come from the verified-byte counter. ByteStream payload bytes are
derived by multiplying origin calls by 4,096 for this exact corpus.
These counters measure logical payload and RPC work. Device I/O and
network overhead require separate measurements. The first lookup follows seeding and
publication. The fixture does not measure a device-cold read,
mixed-load contention or independent host scaling.

Run the acceptance helper tests offline without starting any services.

```sh
sh test/guest/action-lookup/test.sh
```
