# Rust inventory expiry checks

The integration test starts a real native owner with separate ephemeral IPv4 loopback listeners for gRPC and inventory HTTP. It seeds an isolated store with 70 known blobs, opens the inventory through HTTP, and compares the returned digests with the independently sorted fixture. No Node or Python setup is required.

Run the restart regression on Linux with the locked Rust dependencies.

    cargo test --locked --offline --manifest-path native/service/Cargo.toml --test inventory_expiry

It stops an owner with a parked cursor, reopens the same store and requires HTTP 410 for that cursor. The reopened owner reports no idle pin and returns all seeded rows in a fresh snapshot. Reading the last page releases that snapshot.

Run the slow expiry check explicitly.

    cargo test --locked --offline --manifest-path native/service/Cargo.toml --test inventory_expiry -- --ignored

The slow check makes a real ByteStream write and verifies that a continuation ten seconds into the lease still has its original revision and totals. It then polls the idle-pin gauge without making inventory requests, verifies release on the original 30-second deadline, and requires HTTP 410 for the expired continuation. A fresh inventory must include the acknowledged write. The test allows eight seconds of scheduling and observation slack beyond the original deadline. The continuation's timing makes a renewed 30-second deadline fall outside that allowance.

The [capacity guide](CAPACITY.md#inventory-pin-lifetime) describes the owner contract. These checks cover cursor behavior, idle release and snapshot consistency. The existing allocation workload provides separate evidence about file growth and reuse under churn.
