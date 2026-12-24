# Owner filesystem reserve

Set `FORGE_MIN_FREE_BYTES` to a nonnegative byte count when starting a native owner. The default is zero, which disables the check. For example, start an owner with a 1 GiB reserve on its store filesystems.

    FORGE_MIN_FREE_BYTES=1073741824 native/service/target/release/forge-service /path/to/store 9092

Each new write turn samples the Linux filesystem for the payload segment and the index file before changing stored state. To pass, each sample must cover the configured reserve plus the input charged to that file. CAS writes charge the full input bytes, including bytes that could be deduplicated. An action update charges the full encoded result bytes. The index filesystem must also meet the reserve for a CAS write, which can grow redb metadata. An identical action result bypasses the check after verifying the existing result. Blob and action reads bypass the write reserve.

The check uses available blocks for unprivileged users, multiplied by the filesystem fragment size. There are at most two queries per check, with no background polling. Grouped CAS admissions use one check for their initial flush. A retaining owner may check again on a separate placement attempt. The reserve applies to local gRPC owners, including owners behind a frontend or router. Store initialization and explicit maintenance commands have their existing storage behavior.

If a check detects insufficient headroom, the owner returns `RESOURCE_EXHAUSTED`. A failed or unusable filesystem query returns `INTERNAL`. A refusal from the reserve leaves existing cache data intact and cannot initiate retention eviction. Ordinary logical quota pressure may still invoke the configured retention policy. Once a replacement has durably removed its victim, its refill continues the already checked turn. Existing payload sync, index commit and failure-recovery rules still govern both operations.

The check is advisory. Other processes can use space after the sample. This estimate leaves filesystem allocation granularity, journal space, redb growth and filesystem-specific quotas to the existing write and commit error paths. Its sampling runs under exclusive writer access when enabled, so a stalled filesystem query can delay store operations. A single cache can share a volume with other writers. Check filesystem health, available blocks, and workload-specific index growth when sizing the threshold. The [capacity guide](CAPACITY.md) describes admission accounting. The [operations guide](OPERATIONS.md) covers volume recovery.

## Verification

Use the locked Linux service build and Node dependencies described in the [verification guide](VERIFICATION.md#rust-reapi-service).

    cargo test --locked --manifest-path native/service/Cargo.toml store::space::tests
    node scripts/native-space.mjs native/service/target/release/forge-service

The fixture seeds temporary stores with the default, then reopens each with an impossible reserve. It checks batch CAS writes, ByteStream writes, action creation and replacement, identical action results, and reads of the seeded data. A retaining fixture starts at the logical byte cap so it can detect unintended deletion. Temporarily hiding the index path makes the space query fail while the already open index still serves reads. Restoring the path and opening with the reserve disabled exercises recovery. These checks use synthetic stores and an artificial threshold. They do not exercise real volume exhaustion or establish a latency bound for sampling.
