# REAPI retention experiment v1

This measures a single-client churn workload against [Buildbarn bb-storage](https://github.com/buildbarn/bb-storage/tree/0a23ec3805c33cf0b3f99d452199a1fb40c14e7d). Forge uses the Node reference with SQLite WAL/FULL. Buildbarn uses file-backed blocks without persistent state. These profiles have different durability and physical allocation. Results cannot rank equivalent-durability performance, NVMe writes or overall storage efficiency.

## Reproduce

Use a trusted, otherwise idle Linux x86-64 machine with Node 24, Python 3.11+, procfs, GNU stat and free loopback ports 8980 and 9980. The services have no authentication. Run from a clean checkout. The runner checks the release digest before execution, creates a fresh temporary store per trial and terminates each child.

```sh
npm ci --ignore-scripts
curl -fL https://github.com/buildbarn/bb-storage/releases/download/20261223T153852Z-0a23ec3/bb_storage.linux_amd64 -o /tmp/bb_storage
chmod +x /tmp/bb_storage
python3 scripts/compare.py /tmp/bb_storage > /tmp/retention.json
```

Forge limits live unique payload to 1 MiB. Buildbarn has eight active 128 KiB CAS blocks, two spares, separate action and chunk-mapping stores and three 1 MiB indexes. Packing, refresh copies and index collisions affect effective capacity. The initial persistent profile with two spares returned UNAVAILABLE during a scan when refresh ran out of blocks. A 10 ms minimum epoch and eight spares still exhausted unused blocks during a put. Those failures remain unresolved. The ephemeral profile isolates retention. Repeat on larger stores with equivalent sync guarantees before comparing write costs.

The fixed seed-42 trace uses singleton batch RPCs, no retries or repairs and a 5 s deadline. Warm 12 distinct 60 KiB blobs (70.3% of nominal capacity), verify the first two, then issue 100 cold puts, each followed by two hot reads and a fresh read. Finally scan all 112 blobs in order. The scan changes retention. Earlier exploratory runs that waited until the 17th put to make the first hot probe could lose both keys before any reuse. This experiment is separate from the 90% warmup in M1.

Each result must match the pinned request hash. Check every successful read against its requested digest and original bytes. Fail on transport errors, non-miss errors or missing priming and fresh reads. Report hot and scan misses separately. Times include local RPC and decoding, excluding client digest checks. Server CPU covers client execution. Peak RSS includes startup. Both exclude shutdown.

Forge counts payload insert and update bytes outside admission. Buildbarn reports [chunk-store Get refresh bytes](https://github.com/buildbarn/bb-storage/blob/0a23ec3805c33cf0b3f99d452199a1fb40c14e7d/pkg/blobstore/local/flat_blob_access.go#L193-L195) from its Prometheus histogram sum. Both include the final scan. These application counters cannot isolate hot reads or account for metadata, journal or device traffic.

## Shared Linux baseline

[All ten trials](retention-v1.json) ran on the shared overlay filesystem at `5ce02e71e3`. The first pair ran Forge first. Order alternated thereafter. Each cell shows the median across five trials and the observed range. Both servers verified 200 of 200 hot reads and 100 of 100 fresh reads in each trial.

| Metric | Forge reference | Buildbarn |
| --- | ---: | ---: |
| Get refresh bytes | 0 (0–0) | 2,027,982 (2,027,982–2,027,982) |
| Ordered scan hits out of 112 | 17 (17–17) | 15 (15–15) |
| Cold put p50 ms | 3.2191 (2.927–3.465) | 1.5822 (1.3603–2.2257) |
| Cold put p99 ms | 13.8798 (7.0083–22.6344) | 5.7663 (3.5301–10.6008) |
| Hot read p50 ms | 1.8107 (1.7334–2.0051) | 1.5139 (1.3676–2.1741) |
| Hot read p99 ms | 9.1857 (6.6229–17.4394) | 6.2081 (4.6903–14.4973) |
| Server CPU seconds | 1.15 (0.99–1.25) | 0.6 (0.5–0.99) |
| Peak RSS KiB | 88644 (86300–114448) | 92580 (84384–96032) |

The reference took longer on median cold puts and hot reads and consumed more server CPU in these runs. The small sample sizes and unmatched durability prevent extrapolation to native storage or larger workloads. The next comparison needs matched persistence and verified usable capacity, plus separate workloads for tiny entries, edited libraries, batch APIs, ByteStream, action lookup and concurrent clients.
