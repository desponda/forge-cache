# Shared large action lookup cost

Build this private example patch atop the service revision that supports
`FORGE_LOCAL_VERIFY=1` on shared large routers. Both arms must use the
same service executable. Use a disposable Linux guest with `lo` as its
only interface, working procfs including `/proc/self/auxv`, trusted local
etcd and etcdctl 3.7.5, and an existing absolute `TMPDIR` on disposable
Linux scratch that supports anonymous spool files. Allow 1.5 GiB of
guest scratch for the 16 MiB + 1 case, including three voter WALs. Keep
the same vCPU and memory allocation when repeating runs. Use the stock
build without guest topology overrides. The example supervises three
voters, three owners and at most one router at a time. It uses only
loopback and reaps its children. Startup, RPCs and the whole run have
20-second voter, 30-second payload RPC and 420-second run budgets
respectively. Allow extra time for supervised cleanup if imposing an
external deadline.

From the candidate checkout, after applying the private commit, build
with an already populated Cargo cache. Set `ETCD`, `ETCDCTL`, and
`TMPDIR` to the trusted absolute guest-local paths first.

```sh
CARGO_BUILD_JOBS=1 cargo build --locked --offline --release \
  --manifest-path native/service/Cargo.toml --bin forge-service --example verify-load
release="$PWD/native/service/target/release"
test -x "$release/examples/verify-load" && test -x "$release/forge-service"
export TMPDIR
"$release/examples/verify-load" "$release/forge-service" \
  --shared-large 16777217 "$ETCD" "$ETCDCTL" --isolated-loopback \
  >shared-large-abba.jsonl 2>shared-large-abba.stderr
```

Use the actual release path if the build has an explicit target directory
or target triple. Add `--quick` for a separate one-call smoke transcript.
Preserve stderr, the exact candidate Git SHA, binary identities and exit
status alongside each transcript. On the pre-feature stock binary the
first opt-in arm must fail closed at startup. Keep that negative transcript
separate from any measurements.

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
than a nominal p99.

The three dedicated owner TCP relays count bytes accepted by destination
sockets separately in each direction. Per-owner attribution and
phase totals include gRPC/HTTP2 framing and control bytes such as window
updates. They exclude TCP headers, retransmits, client-to-router traffic,
voter traffic and physical I/O. The stream screen requires each seed
owner to transfer one fixture payload for publication. For timed
streaming lookup and download, the total must cover one fixture payload
per completed request, with up to 128 KiB of overhead each. The compact
phase must produce some return traffic within its overhead budget alone.
The router's existing mirror metrics independently count attempted
reads and selections of successful verified results. The harness scrapes its
owned loopback listener outside both timed phases, excluding warm-up
and startup probes. In each phase, it requires matching per-peer counts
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
