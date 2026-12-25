# Quorum REAPI probe

Run the probe against an isolated lab router on IPv4 loopback. It uses REAPI
and ByteStream and leaves fault injection and router selection to the caller.

```sh
CARGO_BUILD_JOBS=1 cargo build --offline --locked \
  --manifest-path native/service/Cargo.toml --example quorum-probe
probe=native/service/target/debug/examples/quorum-probe
"$probe" seed 9092 0 2
"$probe" verify 9093 0 2
# With metadata quorum unavailable, use fresh IDs.
"$probe" unavailable 9093 1000 2
# After metadata quorum recovery, inspect all externally visible state.
"$probe" missing 9093 1000 2
# With metadata quorum healthy and one storage owner down, use seeded IDs.
"$probe" read-only 9093 0 2
# After owner recovery, inspect the reserved companion range and original data.
"$probe" missing 9093 2147483648 2
"$probe" verify 9093 0 2
```

Ranges are half-open and `COUNT` is 1–32. Primary record IDs are 0–2147483647.
Only `missing` accepts the reserved upper half of the 32-bit ID space.
`read-only` verifies the primary range and attempts writes to its companion
range, starting at `FIRST + 2147483648`. Give `unavailable` its own unused
primary range. Reuse the same IDs across routers when checking the same records.
Use a single owner triple for the `read-only` scenario, so the stopped owner
is required for every attempted write.
Each record's action has a file output, stdout and stderr backed by three
different objects. `seed` writes two objects in a batch and sends the other
in multiple ByteStream frames. It writes and reads an initial action result,
then replaces it under the same action key and verifies the final record.

`verify` requires the exact final action, raw batch and stream bytes, a matching
nonzero range, completed upload sizes, and exact presence including rejection
of the file digest paired with the wrong size. `missing` requires the full
missing digest set, definitive `NOT_FOUND` for all reads and status probes,
and a missing action. `unavailable` requires `UNAVAILABLE` or server
`DEADLINE_EXCEEDED` for batch and stream writes and both action operations.
Successful capability requests bracket that phase to show the router stayed reachable.
`read-only` requires exact published action and payload bytes. Presence and
upload-status calls may return those retryable statuses during owner loss.
New writes must be refused, and the new action must fail with a retryable
status or `FAILED_PRECONDITION` for its unpublished output closure.

The probe runs one record at a time. Each holds at most 211 KiB of fixture
payload. The read-only test also constructs one companion record. Upload
frames are at most 32 KiB, unary CAS decoding is capped at 512 KiB, and RPCs
and the full phase have explicit deadlines. A client-side timeout fails
the probe. Successful runs emit one `forge-quorum-probe-v1` JSON line.
`verified_bytes` counts distinct logical payload bytes per verified record.
`refused_first` is the range to audit using `missing` once service recovers.
These checks observe router-visible publication. A separate owner audit
establishes the physical replica contents after a partial or uncertain write.
