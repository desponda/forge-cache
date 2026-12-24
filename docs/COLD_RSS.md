# Cold Store range memory

`cold-rss-v1` measures the first 4 KiB `Store::get_range` of distinct 16 MiB objects. It runs one range or retains four ranges at once, with one range per object. The parent seeds disposable stores. Every trial executes a fresh worker that reopens the store and checks the returned bytes against a small slice computed independently from the fixture seed. The worker calls the public `Store::get_range` API in both builds.

The random corpus uses deterministic SplitMix64 words with distinct CDC chunks. The repeated corpus uses bytes of value 7 with a distinct eight-byte suffix per object. It has 64 ordered 256 KiB chunks per object and five distinct chunks across four objects. Every repeated-case range crosses a known chunk boundary. The report lists chunk counts and the ordered key fingerprint for both stores. A separate test damages a chunk outside the requested interval and requires a cold nonempty and cold empty range to fail authentication.

## Reproduce

Build on Linux with `/proc` and the pinned Rust dependencies cached. Set `TMPDIR` to select the fixture filesystem, with room for the 64 MiB random corpus, the deduplicated repeated corpus and both indexes.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml --example cold-rss
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml --example cold-rss
native/service/target/release/examples/cold-rss > /tmp/forge-cold-rss.jsonl
```

For a before/after comparison, build the exact same `native/service/examples/cold-rss.rs` in both source checkouts with identical toolchain and release settings. Keep the resulting executables separately and run the baseline driver with `--compare /path/to/new/cold-rss`. Both executables then read the same stores from the baseline driver. The report associates each trial with its executable SHA-256 and input slot. The default runs five pairs, alternating pattern and executable order. Use `--quick` for one pair per case. Record source revisions, dirty state, toolchain, and filesystem when comparing reports.

## Interpretation

The parent samples each worker's `/proc` counters after it opens the store and again while it still retains every returned `Vec`. The JSONL report includes `VmRSS` and lifetime `VmHWM` before and after, actual `Vec::capacity()` for each range, total retained capacity, raw process I/O deltas and per-call elapsed nanoseconds. Each worker has a 15-second deadline and bounded report capture. The seed bytes, fixture checks and parent allocations remain outside the worker high-water measurement. The worker builds its small expected slices before the initial sample.

`required_authenticated_logical_bytes` is the size of all cold objects requested, including repeated references. It states the public cold-read contract. It does not count hashing instructions or physical reads. `rchar` and `syscr` include read-like calls and the one-byte start handshake. Write counters include the short report. Storage-byte counters reflect kernel accounting and can stay zero for cached or tmpfs reads. Elapsed time surrounds the API call and excludes the handshake, comparisons and procfs sampling.

Here cold means no in-process manifest proof. The OS cache may already hold the segment and index. RSS is total process residency and includes the reopened Store and allocator state. The baseline sample makes this startup footprint visible. Retained capacity counts the returned allocations even when part of that capacity is no longer logically visible through the slice. Neither measure predicts a live owner's concurrent gRPC memory use.

## Local baseline

The example built against `dbc31d92566557f2dd70763a81cee81162bb6a89` with Rust 1.101.0 in release mode ran five trials per case in an offline ARM64 Linux 7.3.9 VM on tmpfs. All slices matched the fixture. Startup high water ranged from 1,932 to 1,960 KiB.

| Corpus | Retained slices | Total retained capacity | Post-read VmHWM (KiB) | Median total read time (ms) | Range (ms) | `rchar` bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Random | 1 | 16 MiB | 18,368 | 53.153 | 52.989–55.212 | 16,842,753 |
| Repeated | 1 | 16 MiB | 18,276 | 53.408 | 52.955–54.296 | 16,781,313 |
| Random | 4 | 64 MiB | 67,552–67,556 | 212.034 | 211.417–219.040 | 67,198,977 |
| Repeated | 4 | 64 MiB | 67,456 | 212.889 | 212.265–215.740 | 67,125,249 |

`read_bytes` was zero in every trial on tmpfs. The baseline shows retained allocation and process-memory cost for cold 4 KiB ranges under the existing API. It supplies no candidate speedup or device I/O estimate.

## Paired bounded verification

The same full fixture compared `dbc31d9` with the bounded reader on the ARM64 Linux configuration above. Five alternating pairs per case verified all 40 worker results. The table shows process high-water ranges and median total times. Each candidate slice retained exactly 4,096 bytes, including when all four vectors were live.

| Corpus | Slices | VmHWM before (KiB) | VmHWM after (KiB) | Median ms before / after | Median rchar before / after |
| --- | ---: | ---: | ---: | ---: | ---: |
| Random | 1 | 18364–18368 | 2816–2852 | 53.35 / 52.82 | 16842753 / 16842753 |
| Random | 4 | 67512–67556 | 2932–2968 | 213.74 / 210.96 | 67198977 / 67198977 |
| Repeated | 1 | 18276 | 2204–2212 | 53.52 / 27.60 | 16781313 / 790529 |
| Repeated | 4 | 67452–67456 | 2188–2336 | 215.19 / 108.92 | 67125249 / 2375681 |

Cold verification still hashes every logical byte in order. Repeated physical windows can reuse the immediately preceding verified scratch contents. Random data still requires reading the whole payload. This fixture measures Store calls without transport buffers.
