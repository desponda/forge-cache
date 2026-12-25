# Frontend RAM wire test parity

Run from a clean checkout on Linux with Rust, Cargo and the usual native build prerequisites. Cargo builds and supplies the real `forge-service` executable. The tests use synthetic objects, private temporary stores, and ephemeral IPv4 loopback ports. They require no external service.

```sh
cd native/service
CARGO_BUILD_JOBS=1 cargo test --locked --offline --test ram_admission
```

Omit `--offline` when preparing an empty dependency cache. Test processes start within 10 seconds and stop within 3 seconds. Startup validation retains the original 3-second budget for invalid byte limits and 5-second budget for invalid admission policy. The test supervisor owns cleanup on failure.

## Retired Node fixtures

Revision `4b8ebbf2e5cb1751178c589a99c4833340a0ef15` contains both original fixtures. To inspect their source, run the following commands in Git.

```sh
git show 4b8ebbf:scripts/native-ram.mjs
git show 4b8ebbf:scripts/native-ram-admission.mjs
```

The original RAM trial observed 11 owner calls with the cache disabled and 2 with the 2 MiB cache enabled on ARM64 Linux. The original admission workload and owner-call counts are retained in the admission guide. [Frontend RAM](FRONTEND_RAM.md) · [RAM admission](RAM_ADMISSION.md)

## Assertion coverage

| Existing assertion | Rust wire case and independent check |
| --- | --- |
| RAM startup validation, including negative, nonnumeric and over-limit byte counts | `invalid_ram_settings_exit_before_listening` requires exit code 1 and empty stdout for each input. |
| RAM replay with caching off and 2 MiB enabled | `verified_ram_survives_eviction_and_outage_while_metadata_stays_authoritative` checks exact bytes and both real owner counters. Cold partial reads, full reads, cross-frame ranges and empty EOF produce 11 origin calls when disabled and 2 when enabled. Joined calls stay unchanged. |
| Scope, compressor, negative limit and past-EOF validation on warm entries | The same case checks three `InvalidArgument` results and one `OutOfRange`, each without a payload frame or an owner call. |
| Four stalled cache hits, fifth refusal, one cancellation and eviction while reads remain held | The same case uses [an HTTP/2 relay](../native/service/tests/ram_admission/stall.rs) to set the initial stream window to zero on one connection. It verifies acknowledged settings, four HTTP 200 responses without terminal status, no DATA frames, no owner traffic, an empty `ResourceExhausted` response, and a wire `RST_STREAM(CANCEL)`. After cancellation one B fill reaches the owner while the other three A streams remain open. Each receives the original A bytes and a successful gRPC trailer after it gets receive credit. Header and reset witnesses are bounded by 5 seconds and drain by 8 seconds. |
| Replacement ranges, digest plus declared size, outage and stopped-owner eviction | The same case checks one owner call across B-hit and evicted A-miss ranges. A different declared size misses with one call. Cached ByteStream B still succeeds when its owner is stopped while FindMissing and ActionCache return `Unavailable`. Offline eviction reports one blob removal and one action invalidation. After same-port restart, FindMissing reports B, ActionCache and BatchRead miss, the old frontend still serves its verified B copy, and a fresh frontend misses with one owner call. Only `Unavailable` is retried for reconnection, within 10 seconds. |
| Failed initial fills and overlapping independent fills | `first_hit_discards_failed_fills_and_overlapping_misses_stay_independent` checks NotFound, short, corrupt, oversized, and valid bytes followed by a failing trailer. Each error discloses zero frames. An owner stream held before EOF closes after client cancellation within 3 seconds. Two successful fills must both reach the scripted owner before either can finish. The subsequent range is served from RAM and a separate frontend makes call 9. |
| Complete payload and missing gRPC status | `complete_payload_without_grpc_status_never_publishes` uses a raw HTTP/2 owner with HTTP 200, an exact identity message and clean transport EOF without trailers. Both calls return `Unknown` with no payload frames and both reach the owner. |
| Admission startup validation | `invalid_ram_settings_exit_before_listening` also requires the policy error text. |
| Admission workload including the negative reuse result | `mixed_scan_and_reuse_measure_second_hit_against_first_hit` uses the same 13 blobs of 65,555 bytes. The hot key takes 1 origin read to warm with the default and 2 with second-hit. Twelve cold/hot pairs take 24 versus 12 origin reads. Promotion evicts the hot key, and requalification takes two successful full reads. Three passes over four reusable cold keys give `[4, 0, 0]` for first-hit and `[4, 4, 0]` for second-hit. Each phase checks that no owner join occurred. |
| Admission ignores partial and failed fills and preserves prior verified history | `second_hit_counts_only_verified_full_reads_with_successful_trailers` exercises a 3-byte cold range, corrupt, short, missing, rejected trailer, held-and-cancelled full data, and a rejected trailer after an earlier verified fill. Each key requires exactly three owner dispatches in total and then serves a 3-byte hit. The last case proves the unsuccessful second attempt preserves the first verified observation without advancing it. Read and cancellation bounds are 5 and 3 seconds respectively. |

[RAM unit tests](../native/service/src/frontend/ram.rs) separately check probation bounds, key identity, eviction and allocation lifetime at the read deadline. The [telemetry fixture](../native/service/tests/telemetry/ram.rs) checks metrics and coalesced fills. The [Rust load example](RAM_LOAD_RUST.md) measures a different versioned workload with four hot keys and 128 cold keys. The parity cases above retain the original wire conditions independently of those suites.

The Linux CI service step runs this suite through `cargo test --locked`. The retired scripts’ machine-readable summaries captured the fixed owner-call outcomes listed above. The Rust suite asserts those outcomes directly.
