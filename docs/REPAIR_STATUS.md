# Repair queue status

Run the command with the active router's action directory, from the same Linux host, network namespace and effective user as the router.

```sh
forge-service repair-status "$ACTION_DIR"
```

The router answers over an abstract Unix socket named from the action directory's device and inode. Both sides check the kernel-reported peer UID. The command validates the immutable base layout and the membership published by atomic rename. It checks the reply's generation and membership fingerprint against that snapshot. A replacement action directory can have the same generation and a different membership. The fingerprint stays on the private socket and the command prints only the status report. Use the CLI and router from the same build. The command acquires no placement lock. The router uses its existing redb handle and opens and scans one read transaction outside the store lock. No TCP listener, token, socket file or second action store handle is involved.

Exit 0 prints one versioned JSON object.

| Field | Meaning |
| --- | --- |
| `version` | Report format version, currently 1. |
| `generation` | Committed membership generation as an exact decimal string. |
| `entries` | Distinct queued digests at the sampled revision. |
| `capacity` | Maximum queued digests, currently 65,536. |
| `logical_bytes` | Sum of queued object sizes, counting each digest once. |
| `groups` | Zero-based groups in committed placement order. Each has `group`, `entries` and `logical_bytes`. Counts include groups with no queued work. |

Group totals use the current placement. They count durable obligations, including repairs that are in progress or still awaiting verification. Logical bytes describe the objects in the queue. Replica traffic, bytes missing on disk, device writes and progress through an inventory sweep require separate measurements. An empty queue can coexist with missing or corrupt replicas. [Repair obligations](decisions/0009-rolling-restarts.md) · [Owner capability checks](HEALTH.md) · [Live reconciliation](RECONCILE.md)

A sample checks each queued digest and size record up to the queue's capacity, with one scan at a time and at most one scan started per second. It stops between reads when the one-second scan budget expires. An in-flight disk read can exceed the budget and pin the revision until it returns. The client allows two seconds for the socket exchange after reading the map. A busy store or rate limit returns an error. Retry after a short delay. A router without the diagnostic, a stopped router, a failed socket bind or a corrupt map or queue produces a nonzero exit and diagnostic on standard error. No partial totals are printed. Check router logs and preserve the action directory when investigating corruption.

The kernel releases the router's abstract listener after process exit, including SIGKILL. An occupied abstract address delays diagnostics until its binder releases it. The router retries once a second and continues serving REAPI.

## Verification

From a clean checkout on Linux with the locked Rust dependencies cached, run
the internal checks and the process fixture.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml repair_snapshot
cargo test --offline --locked --manifest-path native/service/Cargo.toml repair_status_rejects_replaced_directory
cargo test --offline --locked --manifest-path native/service/Cargo.toml --test repair_contracts status::
```

The previous driver is available in Git at `cb86176:scripts/native-repair-status.mjs`.

The Rust fixtures check an empty queue, duplicate admission, snapshot isolation, independent group totals, a damaged queue row and occupancy at and beyond capacity. A scan paused between records must let an action-store write proceed. The membership fixture replaces a disposable action directory after validation with a different directory at the same generation. It requires rejection of the old snapshot and checks that a fresh snapshot yields the unchanged public report without the fingerprint. The process fixture creates two groups, queues distinct known sizes during paired owner outages, checks duplicate accounting and reads acknowledged bytes through the active router. It kills and restarts the router with a nonreading client attached and verifies that an identically named ordinary file survives. It holds the diagnostic address open across startup, pauses a diagnostic client and checks action writes before and after the address becomes available. Eight concurrent polls run alongside additional action writes. The fixture then restores owners one group at a time and verifies the repaired bytes directly. It also checks an inactive router and damaged membership in the disposable directory.
