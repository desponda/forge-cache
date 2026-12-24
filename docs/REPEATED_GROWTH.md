# Repeated offline weighted growth

Run the Rust integration test on Linux from the repository root. Use the default
debug profile to exercise the existing reclamation crash checkpoint.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml --test repeated_growth
```

The fixture writes 24 distinct 4 KiB blobs to three replicas each, eight per
generation. A write enters the test's acknowledged set only after all three
store writes succeed. Each phase also replaces the same action result with two
references to acknowledged blobs. Setup uses private, disposable store
directories and writes the initial v1 placement and membership records. Ports
are labels in offline commands. The test starts no listeners and uses no
external services.

| Committed generation | Operation | Weights | Bucket counts | Objects copied per destination |
| --- | --- | --- | --- | --- |
| 1 | Initial mirror | 1 | 65,536 | — |
| 2 | First addition | 1, 2 | 21,845, 43,691 | 6 |
| 3 | Second addition | 1, 2, 3 | 10,923, 21,845, 32,768 | 9 |
| 4 | Replace one original owner | 1, 2, 3 | 10,923, 21,845, 32,768 | 2 |

The expected per-object routes are fixed vectors. Their reference assigns all
65,536 seats by highest rational priority, breaking ties in favor of earlier
groups. At each addition it fully sorts each old group's buckets by rank.
Each digest prefix selects one bucket. The test models inventories from
those routes and its own acknowledgement ledger. It
checks exact digests and payloads, historical and current rows, action bytes,
and growth's scanned and moved counts. The second addition includes moves
from both old groups and blobs that move twice. The rebuilt owner must contain
only its current rows. The retired volume retains its exact prior inventory.
See the [placement decision](decisions/0008-weighted-growth.md).

The test blocks the second growth's membership staging path. The command fails
after copying, checking, and syncing all three targets. The fixture reopens the
complete but unpublished targets to verify their contents, checks that
generation 2 still governs the old owners, and retries with fresh target
directories. It also checks that reclamation refuses a stale generation
after growth and after replacement, and that a retired volume cannot
serve as a rebuild donor.

The debug reclamation run stops at the first durable removal using the existing
commit checkpoint. The fixture sends SIGKILL, reopens all stores, checks the
exact partially applied inventory, and retries from the original cursor. The
physical payload file must remain byte-for-byte identical through reclamation.
The release profile exercises ordinary reclamation without the checkpoint.
Subprocesses have per-command deadlines and are reaped on failure.

This fixture covers offline state transitions and process interruption using
small local stores. The growth injection is a publication failure, and SIGKILL
is exercised during reclamation. Live RPC traffic, filesystem power loss, and
endurance remain covered by the broader verification and production plans.
See [weighted growth](VERIFICATION.md#weighted-growth) and the
[production gates](PRODUCTION.md).
