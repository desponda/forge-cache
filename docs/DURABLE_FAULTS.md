# Durable append fault verification

The Rust fixture runs directly against the Linux service over IPv4
loopback. Each trial uses a private temporary directory and verifies
CAS presence, exact bytes and explicit item statuses through the
ordinary gRPC entry points. Linux `/bin/sh` ignores the numeric
`SIGXFSZ` in the disposable child before it execs the service. Before
applying `RLIMIT_FSIZE` to the owned, unreaped child, the fixture uses
procfs to verify the running executable and its inherited signal
disposition. Run as an ordinary user with procfs and a writable local
filesystem that supports inotify.

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --test durable_append_faults \
  -- --test-threads=1 --show-output
```

Linux service CI runs this target as part of `cargo test --locked`.
The retired scripts are available in Git at
`4b8ebbf:scripts/native-fsize.mjs` and `4b8ebbf:scripts/native-crash.mjs`.

| Script assertion | Rust witness |
| --- | --- |
| Short segment write | Before sending data, cap the ready owner at 3 MiB plus 393,216 bytes. Acknowledge the 3 MiB prefix, then force an `INTERNAL` result after the second chunk of a four-item batch is only half written. Check the file byte for byte. Same-process writes of a new marker and a manifest sharing only committed chunks also return `INTERNAL`. |
| Unpublished suffix and trim | The prefix remains readable and all interrupted items remain absent across an unlimited reopen. The excess bytes still consume quota. An otherwise fitting combined blob returns per-item `RESOURCE_EXHAUSTED` before trim. The first trim reports 393,216 reclaimed bytes and the second reports zero. Retry the shared manifest and four items, then verify the exact segment and CAS contents on a further reopen. |
| Index writeback refusal | Acknowledge action revision 1 before reducing the child limit to zero. Replacing it must return `INTERNAL`, `UNAVAILABLE` or `CANCELLED`. Require the uncertain-commit diagnostic and exit code 1 within five seconds of the refusal. Check the unchanged payload bytes, original action and its CAS dependency after reopen, then retry revision 2. |
| Process loss | Run seeds 42, 43 and 44. For each seed, kill on a payload or index modification notification, or on the first acknowledgement in a race of distinct singleton requests. Require actual SIGKILL. Check exact anchors, acknowledgement survival, and all-or-none visibility for each batch. Later writes must be absent at first reopen, then survive a second SIGKILL once acknowledged. The second reopen must preserve the original visibility ledger. |

The killed RPC may return `UNAVAILABLE`. Forced process exit can also
interrupt the connection before any server status arrives. Both crash
and index writeback cases accept a local Tonic transport error in that
case. A wire `UNKNOWN` remains a failure. An unacknowledged singleton
can still commit. An inotify modification can arrive after the
corresponding commit, so the crash cases use the observed replies and
reopened contents as their oracle. The file-size cases exercise real
EFBIG and process fencing. [Index sync fault tests](VERIFICATION.md#index-sync-failures)
inject sync failures at different boundaries. [Volume recovery](VOLUME_RECOVERY.md)
separately exercises mount, identity and capacity checks. Physical
disk exhaustion, power loss and failure across physical hosts remain
outside this fixture.
