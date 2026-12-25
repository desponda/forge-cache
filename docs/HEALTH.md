# Live cluster diagnostics

Run the diagnostic on the cluster host with the same action directory used by the router. It probes the committed owner ports directly, so the router can be running or stopped.

```sh
forge-service cluster-health "$ACTION_DIR"
```

The command reads `placement.v1` and `members.v1` under a nonblocking shared placement lock. It validates the checksums and reconstructs the current bucket map before contacting any owner. It ignores staging files and opens no action or CAS store. If the lock is busy, wait for the exclusive operation to finish and retry. If membership is missing or invalid, inspect the action directory and follow the recovery procedure for the last operation. Preserve the existing files and owner directories. [Mirror replacement](VERIFICATION.md#replacing-a-mirror) · [Weighted growth](VERIFICATION.md#weighted-growth)

Each configured port receives a loopback gRPC Capabilities request pinned to its committed store identity. To count as responding, a standard owner must accept the pin and return exactly one matching identity header. The command starts at most 24 probes under a common two-second network deadline. Local map reads and process startup are outside this deadline. The shared placement lock is held until the probes finish. An owner can change state after its response.

## Reading the result

Standard output contains one JSON object with the committed `generation` and a `groups` array in placement order. Each group contains its zero-based `group` index, `ports`, `weight`, assigned `buckets`, `responding_members`, `status` and an `owners` array in port order. Each owner entry contains `port`, `status` and probe `elapsed_ms`. The output includes no store IDs or credentials.

| Owner status | Meaning |
| --- | --- |
| `ok` | The endpoint accepted the pin and returned the committed identity. |
| `identity_mismatch` | The endpoint returned the wrong identity, repeated the identity header, or rejected the pin. Check the volume-to-port assignment and the committed generation. |
| `wrong_role` | A successful Capabilities response supplied no standard-owner identity. This can occur when a retaining owner or router listens on an owner port. |
| `transport_error` | The connection or RPC transport failed. Check the expected listener and owner process. |
| `rpc_error` | The endpoint failed the capability call. Check owner logs, admission and version compatibility. |
| `timeout` | The connection or pinned call did not finish within the probe deadline. Check the process and host load. |

If a listener explicitly rejects the pin, an unpinned Capabilities call within the same deadline can identify a non-member role. It cannot turn the rejection into success.

| Group status | Owners that passed |
| --- | ---: |
| `full` | 3 |
| `one_unavailable` | 2 |
| `two_unavailable` | 1 |
| `lost` | 0 |

Exit code zero requires every group to be full. If any probe fails, the command still prints the populated report and exits with code 1. A missing or invalid map or failure to acquire the lock exits with code 1 and a diagnostic on standard error before a report is emitted. Use `forge-service inspect-cluster "$ACTION_DIR"` for the topology without contacting endpoints.

The Capabilities exchange checks endpoint response, role and pinned identity at the time of the probe. Group status describes those observations only. Verify payload bytes and router behavior separately with known-digest requests. Treat this as a diagnostic for the trusted single-host layout. [Production requirements](PRODUCTION.md)

## Verify on a disposable cluster

From the repository root on Linux with the locked Rust dependencies cached, run:

```sh
cargo build --offline --locked --manifest-path native/service/Cargo.toml --bin=forge-service --example forge-verify
native/service/target/debug/examples/forge-verify native-health native/service/target/debug/forge-service
```

The fixture uses six owners in two groups. It checks a running router, exact group counts, missing owners, swapped ports, a retaining owner, stalled listeners, recovery, the offline inspection command and malformed committed membership. It creates its own disposable action and store directories and assigns ephemeral loopback ports. Set `TMPDIR` to a writable local filesystem if the default temporary directory is unsuitable. No existing cache data or fixture files are needed. The two simultaneous stalls check that the deadlines do not accumulate per owner.
