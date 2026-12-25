# Rust-only native gRPC contract

Run from the repository root on Linux with the pinned Rust dependencies available to Cargo:

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml --test wire_contract
```

Cargo builds the native `forge-service` executable and passes its path to the integration test. The fixture starts it on an ephemeral IPv4 loopback port with a private temporary store and a cleared environment. The test uses the Rust toolchain and Cargo dependencies. Node, Python and Bazel are unnecessary.

The fixture uses Tonic for HTTP/2 framing and status trailers. It sends hand-encoded protobuf requests to literal RPC paths and reads responses through minimal independently declared message fields or exact byte vectors. Fixed SHA-256 values describe the synthetic payloads. The batch test checks ordered mixed outcomes, digest and length errors, unsupported request settings, the batch byte limit, an implicit empty object and admission at an exact object limit. The stream and action test checks a rejected write offset, successful split upload, committed status, range and EOF responses, dependency checks and preservation of the earlier action after a rejected replacement. After reopening with a damaged synthetic payload, it requires both a range read and its dependent action lookup to fail with `DATA_LOSS`.

The interrupted-upload test closes an unfinished body and sends an extra frame after `finish_write`. It then holds four uploads open, including a full `finish_write` message without clean EOF, and requires a separate read to hit the transfer limit before resetting the uploads. A separate idle upload reaches its gRPC deadline. The fixture checks that no rejected upload is published, including across process restart, and that a retry at a nonzero offset is rejected. A replay from zero earns a committed acknowledgement and returns exact bytes after another restart.

The idle-read test uses an HTTP/2 connection with zero receive credit per stream. It holds four responses without reading their bodies and checks that a fifth read encounters transfer backpressure. Cancelling the idle streams must free all four slots promptly. A second set remains open past the owner's 30-second body deadline. Four replacement reads must obtain headers while the old bodies remain unconsumed. A final range read verifies exact bytes and clean EOF. This test takes at least 31 seconds.

Startup, RPCs and child reaping have separate deadlines. The [shared process harness](RUST_PROCESS_HARNESS.md) retains the disposable store directory through reaping and captures bounded diagnostic output. All payloads and fault injections stay in those stores. The fixture covers the direct-owner verification workload and its negative wire cases. For the wider protocol and recovery suite, see [Rust REAPI verification](VERIFICATION.md#rust-reapi-service).

## Native protocol fixture parity

Run both targets on Linux to cover direct owner and single-owner frontend behavior.

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --test wire_contract --test frontend_contract
```

Linux CI runs both targets through the default service suite. The assertion maps record coverage of the retired direct-owner and frontend Node drivers, including paired restart and transport checks. [Frontend contract guide](FRONTEND_CONTRACT.md)

The original drivers are available at revision `582035d738d59f0d45d9641ca3995dcb486a7384`. Inspect their historical source with Git.

```sh
git show 582035d:scripts/native-grpc.mjs
git show 582035d:scripts/native-frontend.mjs
```

| Direct-owner Node assertion | Rust evidence |
| --- | --- |
| Default instance, SHA-256 and action updates; distinct 3 MiB batch and 16 MiB blob limits; no split, splice or CDC wire parameters | `direct_owner_reopen_preserves_wire_state_and_exact_dashboard_accounting` decodes minimal independent capability fields before and after reopening. It requires the exact over-limit ByteStream upload status and diagnostic for a declared 16 MiB plus one byte. |
| Mixed batch replies, implicit empty object, wrong digest and size, unsupported compression, exact batch cap and 4,097-entry request refusal | `batch_wire_distinguishes_item_errors_and_request_failures` covers per-item outcomes and exact reply fields. The reopen case accepts two 1.5 MiB items, checks that the preceding 3 MiB plus one-byte update published none of its items, rejects that combined read and both 4,097-entry requests, and checks wrong-instance and non-SHA-256 reads. Actual mixed and exact-limit reads run before and after reopen. |
| ByteStream names, offsets, upload validation, cancel and EOF | The reopen case checks malformed resource names, using read names for writes or status, a changed upload name, wrong digest, short or excessive payload, trailing data, out-of-order offset and the 4,096-byte resource-name bound. `interrupted_uploads_require_clean_eof_and_retry_from_zero` separately resets held uploads before and after a prefix or finish frame, verifies absence across restart and requires a clean retry from offset zero. |
| Large multipart upload, committed status, serial and concurrent ranges, failed ranges | The reopen case writes the original 3 MiB plus 3-byte payload in 256 KiB frames. It checks exact output for five sequential intervals and four concurrent intervals, including unaligned boundaries, clipping and EOF. Missing and invalid requests expose no data. The status and range checks repeat after reopen. |
| Four active prefix uploads and four queued 1.5 MiB uploads on the same connection | `queued_large_uploads_leave_same_connection_credit_for_four_active_writes` observes the four active prefixes on the wire and verifies all four transfer permits are occupied. It observes four incomplete queued bodies on that connection before releasing active final frames, retaining the original 200 ms release interval. All eight acknowledgements and both resulting blobs are verified. Each upload keeps its 10-second deadline. |
| Missing action, missing file or log dependency, unsupported output directory and restart persistence | The reopen case checks rejection of missing output, stdout and stderr and an unsupported directory, with earlier action contents preserved after each rejection. It compares the final output filename, digest, stdout and exit code through reopen. Owner HTTP counts show that three references to one digest count as one action, and valid restoration and rejected replacement preserve the expected reverse references. |
| Owner dashboard routing, pins and storage accounting | After reopen, the case checks dashboard headers and assets, rejected methods, origin and query, and complete ownership responses for shared, unique, absent and malformed keys. Two snapshots establish stale-cursor refusal. Inserting one new byte leaves the pinned 35-object totals unchanged and raises fresh indexed bytes by one. Both pages must contain the exact 35 CAS hashes and the expected action. A consumed cursor returns 410. |
| Exact metrics before traffic, while pinned and after completing or reopening pagination | The case reconciles every batch, ByteStream, upload and idle-pin sample against the known calls and payloads. Stream origin plus joined is 10, with at most three joins. Upload counters cover only the two inventory-phase updates. The samples require the expected media type, cache policy, terminal newline and unique series. |

The reopen case preserves the original 10-second RPC and readiness deadlines, 5-second HTTP exchange deadline and 3-second shutdown deadline. The queued upload case uses an additional bounded wire witness to establish that the four queued bodies are present before release.
