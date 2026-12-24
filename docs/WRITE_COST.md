# Retained owner write cost

Run the fixed fixture from the repository root on Linux with procfs mounted and
the locked Rust dependencies available locally.

```sh
cargo run --offline --locked --release --manifest-path native/service/Cargo.toml --example write-cost
```

The example opens a fresh private directory under `TMPDIR` (or the platform
temporary directory) and runs the service's `RetainingStore` in second-chance
mode. It removes the store when the example returns or unwinds. Select `TMPDIR`
to compare filesystems. The example runs in one process without a server or
network traffic, holds 36 MiB of input, and uses a 2.25 MiB segment quota. Its
fixed inventory consists of 512 KiB blobs with one shared 256 KiB prefix and
one distinct 256 KiB suffix each. The example checks the actual chunk boundaries
against that layout.

| Phase | Work inside the sample | Logical upload bytes | New chunk payload bytes |
| --- | --- | ---: | ---: |
| `new` | Insert eight distinct blobs into the empty store | 4,194,304 | 2,359,296 |
| `duplicate` | Resubmit the same blobs 64 times | 33,554,432 | 0 |
| `hot` | Read and verify the first blob 128 times | 0 | 0 |
| `pressure` | Replace 64 cold objects. Read the hot object before each replacement and verify each newly written object immediately. | 33,554,432 | 16,777,216 |

The prefix retains a live reference throughout churn. Each replacement
therefore admits exactly one suffix even when it reuses space vacated by its
victim. The fixture checks returned victim identities against insertion order,
requires second-chance rotations, and verifies exact survivors and absences
before and after a clean reopen. Every successful fresh put is checked against
the submitted bytes. Seed and duplicate checks run outside their samples.
Pressure verification reads bypass the popularity bit for the newly written
object so only the designated hot object earns a second chance.

On success the example emits one JSON line with `schema_version: 1`. Each phase
reports:

- Logical bytes submitted and verified logical bytes returned inside the sample.
- Process-wide deltas from `/proc/self/io`. `wchar` counts bytes accepted by
  write-like calls and `syscw` counts write-like calls. This interval includes
  process I/O from payload and index work.
- `wchar_per_new_chunk_payload_byte`, the process bytes divided by the new
  payload admitted by the fixture. Phases with zero new payload report a null
  ratio and retain the raw counters.
- Segment and redb index footprint before and after the sample. Apparent length
  and allocated bytes (`st_blocks × 512`) are recorded separately for each file.

The pure hot phase requires both process write deltas to be zero and both
store files to have matching full-file SHA-256 fingerprints across the phase.
Counter sampling excludes fixture generation, store open and close, footprint
and fingerprint reads, final inventory checks, cleanup and output. Footprint
observations are endpoints and cannot reveal transient allocation. The
experiment measures one CAS-only owner with singleton admission on a synthetic
distribution. It provides no layer-by-layer split of process write traffic,
durability benchmark, device write count or hardware write-amplification
estimate.

## Reference run

Two fresh stores on ARM64 Alpine Linux (kernel 7.3.9) with `TMPDIR` on tmpfs
produced identical release-build results. Fresh admission reported 2,525,696
`wchar` over 57 `syscw` calls (1.071 bytes per newly admitted payload byte).
Pressure reported 19,460,096 `wchar` over 896 calls (1.160 bytes per newly
admitted payload byte), with 55 gap and nine tail replacements. The duplicate
and hot phases both reported zero for both counters. After seeding and after
pressure, the segment occupied 2,359,296 allocated bytes and the index
occupied 606,208 allocated bytes on that filesystem. All eight live objects
and all 64 evictions were verified after a clean reopen.
