# Owner filesystem reserve

Set `FORGE_MIN_FREE_BYTES` to a nonnegative byte count when starting a native owner. The default is zero, which disables the check. For example, start an owner with a 1 GiB reserve on its store filesystems.

    FORGE_MIN_FREE_BYTES=1073741824 native/service/target/release/forge-service /path/to/store 9092

Each new write turn samples the Linux filesystem for the payload segment and the index file before changing stored state. To pass, each sample must cover the configured reserve plus the input charged to that file. CAS writes charge the full input bytes, including bytes that could be deduplicated. An action update charges the full encoded result bytes. The index filesystem must also meet the reserve for a CAS write, which can grow redb metadata. An identical action result bypasses the check after verifying the existing result. Blob and action reads bypass the write reserve.

The check uses available blocks for unprivileged users, multiplied by the filesystem fragment size. There are at most two queries per check, with no background polling. Grouped CAS admissions use one check for their initial flush. A retaining owner may check again on a separate placement attempt. The reserve covers native owner writes only, including writes to owners behind a frontend or cluster router. Frontend and router startup reject the setting whenever it is present, including when set to zero. Store initialization and explicit maintenance commands have their existing storage behavior.

Provision separate filesystem headroom for the cluster router's action directory. Action results and durable repair metadata share its index. Size and monitor the physical reserve for that index separately from the CAS owner settings, including metadata growth and pages held by diagnostic snapshots. The repair backlog limit caps entries and leaves physical allocation to the filesystem.

If a check detects insufficient headroom, the owner returns `RESOURCE_EXHAUSTED`. A failed or unusable filesystem query returns `INTERNAL`. A refusal from the reserve leaves existing cache data intact and cannot initiate retention eviction. Ordinary logical quota pressure may still invoke the configured retention policy. Once a replacement has durably removed its victim, its refill continues the already checked turn. Existing payload sync, index commit and failure-recovery rules still govern both operations.

The check is advisory. Other processes can use space after the sample. This estimate leaves filesystem allocation granularity, journal space, redb growth and filesystem-specific quotas to the existing write and commit error paths. Its sampling runs under exclusive writer access when enabled, so a stalled filesystem query can delay store operations. A single cache can share a volume with other writers. Check filesystem health, available blocks, and workload-specific index growth when sizing the threshold. The [capacity guide](CAPACITY.md) describes admission accounting. The [operations guide](OPERATIONS.md) covers volume recovery.

## Verification

Run from the repository root on Linux with the locked Rust dependencies cached.

    cargo test --offline --locked --manifest-path native/service/Cargo.toml store::space::tests
    cargo test --offline --locked --manifest-path native/service/Cargo.toml failed_repair_insert_with_pinned_snapshot
    CARGO_BUILD_JOBS=1 cargo build --offline --locked --manifest-path native/service/Cargo.toml --bin=forge-service --example forge-verify
    native/service/target/debug/examples/forge-verify native-space native/service/target/debug/forge-service

The wire fixture uses IPv4 loopback and disposable temporary directories on a writable local filesystem with spare space. It checks frontend and router startup refusal, then seeds temporary owner stores with the default and reopens each with an impossible reserve. It checks batch CAS writes, ByteStream writes, action creation and replacement, identical action results, and reads of the seeded data. A retaining fixture starts at the logical byte cap so it can detect unintended deletion. Temporarily hiding the index path makes the space query fail while the already open index still serves reads. Restoring the path and opening with the reserve disabled exercises recovery.

The authority test pins a diagnostic revision, commits one action update, and fails a repair insertion on either side of an index sync while another action update is waiting. The pinned counts stay stable and the waiting writer is fenced. After reopen, the acknowledged action remains and the debt batch is either absent or complete. These synthetic checks leave real filesystem exhaustion, power loss and sampling latency to separate qualification.
