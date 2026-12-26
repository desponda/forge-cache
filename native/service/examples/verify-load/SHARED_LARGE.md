# Shared large action lookup cost

Run from a clean checkout containing the shared large router support for
`FORGE_LOCAL_VERIFY=1`. Both arms use the same `forge-service` binary.
Use a disposable Linux guest with only `lo`, working procfs including
`/proc/self/auxv`, local etcd and etcdctl 3.7.5, and an existing absolute
`TMPDIR` on scratch that supports anonymous spool files. Allow 1.5 GiB
of guest scratch for the 16 MiB + 1 case, including three voter WALs.
Match vCPU and memory allocations across runs. Build without guest
topology overrides.

The driver supervises three voters, three owners and one router at a time
using only loopback. It has a 20-second voter startup limit, a 30-second
payload RPC limit and a cooperative 420-second run budget. Synchronous
store reopen, filesystem operations and process reaping can outlast
that budget. Use an outer watchdog. The command below uses GNU
`timeout` to send TERM to the process group at 450 seconds and KILL
15 seconds later. Retain an independent guest power-off deadline if
the guest kernel itself can stall. On a minimal guest without GNU
`timeout`, use the disposable guest launcher to enforce that deadline
and retain the guest command's exit status.

Build offline with an already populated Cargo cache. Set `ETCD` and
`ETCDCTL` to trusted absolute paths in the guest and `RESULT_ROOT` to
an existing directory whose files will survive guest shutdown.

```sh
(
  set -eu
  : "${ETCD:?set ETCD to the guest-local etcd executable}"
  : "${ETCDCTL:?set ETCDCTL to the guest-local etcdctl executable}"
  : "${TMPDIR:?set TMPDIR to disposable guest scratch}"
  : "${RESULT_ROOT:?set RESULT_ROOT to a retained output directory}"
  export TMPDIR
  CARGO_BUILD_JOBS=1 cargo build --locked --offline --release \
    --manifest-path native/service/Cargo.toml --bin forge-service --example verify-load
  release="${RELEASE_DIR:-$PWD/native/service/target/release}"
  test -x "$release/examples/verify-load"
  test -x "$release/forge-service"
  out=$(mktemp -d "$RESULT_ROOT/shared-large-abba.XXXXXX")
  printf 'Trial output %s\n' "$out"
  git rev-parse HEAD >"$out/source-revision"
  status=0
  timeout -k 15s 450s "$release/examples/verify-load" "$release/forge-service" \
    --shared-large 16777217 "$ETCD" "$ETCDCTL" --isolated-loopback \
    >"$out/report.jsonl" 2>"$out/stderr.log" || status=$?
  printf '%s\n' "$status" >"$out/exit-status"
  exit "$status"
)
```

Set `RELEASE_DIR` to the actual build output directory when using
an explicit target directory or cross-compiling. For a separately
staged guest, carry the recorded clean source revision and the matching
binary hashes with the executables. Repeat the run in a fresh guest
with a new output directory. Add `--quick` for a separate one-call
smoke run. Keep failed and partial transcripts with their exit status
and stderr. A pre-feature router that otherwise supports the fixture is
expected to refuse the first opt-in arm at startup.

The fixture seeds one deterministic SHA-256 blob, transfers it to all
three enrolled owners, and publishes an action whose only output refers
to it. The seed publication must stream the full payload from each
owner. After verifying healthy pinned ownership and one receipt plus one
action, it runs off/on/on/off on the same voter processes, owner
processes, placement and stores. All owners have the verifier enabled
throughout. Each arm starts a fresh router and private spool, warms one
lookup and download, then performs eight serial GetActionResult calls
followed by eight full ByteStream reads. Every measured lookup requires
exactly one matching action result and a clean terminal status. Every
download requires exact length, SHA-256 and clean terminal status.
There are no client retries. The harness checks the unchanged bootstrap
hash and placement revision, zero debt, and all three pinned copies
after strict store reopen.

Use only a zero exit with four `arm_complete` rows in the declared
order and a final `complete` row. Use the `verify-load-shared-large-v2`
workload receipt to identify the counter-enabled trial. Each arm must
have exactly one lookup and one download `phase` with `wire_ok:true`,
`mirror_counters_ok:true` and the same count.
Compare off versus on in arms 1–2 and arms 4–3, retaining both differences,
raw per-call times and aggregate per-phase times. The sum of phase
elapsed times includes both operations and excludes setup, warm-ups,
counter settling between phases and authority probes. The ByteStream
phase is the streamed negative control. Retain its timings even if
they regress. With eight calls per phase, raw times are more informative
than a nominal p99. Repeated ABBA runs have the same outer and inner
positions for each setting. Treat timing and CPU results as fixed-order
observations. A mirrored order would be needed to test position effects.

The three dedicated owner TCP relays count bytes accepted by destination
sockets separately in each direction. Per-owner attribution and
phase totals include gRPC/HTTP2 framing and control bytes such as window
updates. They exclude TCP headers, retransmits, client-to-router traffic,
voter traffic and physical I/O. The stream screen requires each seed
owner to transfer one fixture payload for publication. For timed
streaming lookup and download, each selected owner must send at least
one fixture payload per item selected from that owner. Total traffic may
include up to 128 KiB of overhead per call. Each selected owner must
show traffic in both directions, including in the compact lookup phase.
The compact phase keeps its aggregate return-traffic ceiling of 128 KiB
per call. Unselected owners may still exchange HTTP/2 control traffic.
The router's existing mirror metrics independently count attempted
reads and selections of successful verified results. The harness scrapes its
owned loopback listener outside both timed phases, excluding warm-up
and startup probes. The warm-up still checks aggregate wire traffic. In each phase, it requires matching per-peer counts
of attempts and selections and exactly one selection per completed
client call in aggregate. The action has one dependency and no other
clients run. The metric has no RPC-method label and does not live at the
owner. Together with the compact TCP threshold, an opt-in lookup phase
shows router acceptance of compact owner proofs with no counted retries.
It cannot independently count owner hash executions or attribute a
particular selection to an individual client call.

The relays stay in both arms and their overhead can affect elapsed time
and CPU scheduling. Procfs
CPU user/system ticks cover router and owner processes within each
sample interval, including the brief post-phase count settling. They
exclude client, relays and voters. Report ticks with the recorded
`user_hz` taken from the kernel's `AT_CLKTCK` entry. The reader works
on musl without `getconf`, rejects missing or malformed clock metadata,
and never substitutes an assumed tick rate. Treat low counts as
low-resolution. Loopback totals include all guest-local traffic and are
a secondary diagnostic. The
serial, page-cache-warm workload provides no standalone production
latency, pool, contention or disk performance result.

## Measured on one Linux host

At `7e561e97` four fresh ARM64 Linux guests ran the release driver
sequentially on one host. Each used four vCPUs, about 4 GiB RAM,
memory-backed scratch, etcd 3.7.5 and one 16,777,217-byte file. All
four completed the same off/on/on/off order. Each arm passed the eight
lookup and eight download checks. Each run verified three copies after
strict reopen.

| Run | Eight lookups plus eight downloads, off | On | On / off |
| --- | ---: | ---: | ---: |
| 1 | 841.89 ms | 676.29 ms | 0.803 |
| 2 | 820.02 ms | 671.50 ms | 0.819 |
| 3 | 826.75 ms | 674.02 ms | 0.815 |
| 4 | 826.13 ms | 668.94 ms | 0.810 |

Each column averages the two arms of the same kind in that run.
The median of the four paired time ratios was 0.8125. In the lookup
phase alone, per-arm medians averaged 38.3–38.8 ms off and 19.0–19.3 ms
on. Eight lookups transferred about 134.34 MB from owners to the router
with streaming and 608 bytes with local verification. The downloads
transferred about 134.34 MB in both settings. These are relayed TCP
payloads including RPC framing.

Router plus owner CPU during eight lookups was 405–425 ms off and
145–155 ms on at 100 ticks/s. Download elapsed time ratios ranged
from 0.988 to 1.008. The download CPU ratio reached 1.044 in one run.
The owner still checks the complete output on each lookup. No savings
in physical disk traffic, production build time or fleet cost were
measured here.
