# Rust inventory expiry checks

The integration test starts a real native owner with separate ephemeral IPv4 loopback listeners for gRPC and inventory HTTP. It seeds an isolated store with 70 known blobs, opens the inventory through HTTP, and compares the returned digests with the independently sorted fixture. The shared Rust process supervisor retains the temporary store until the child is reaped, including after an exit wait times out. No Node or Python setup is required.

Run the cursor competition and restart regression on Linux with the locked Rust dependencies.

    cargo test --locked --offline --manifest-path native/service/Cargo.toml --test inventory_expiry

Two concurrent requests use the same cursor. Exactly one returns the next page on the original revision. The other gets HTTP 503 if the page worker is busy or HTTP 410 if the cursor was already consumed. Replaying that cursor after both requests finish returns HTTP 410. The test crashes the owner with the winning continuation parked, reopens the same store, and requires HTTP 410 for that continuation. The reopened owner reports no idle pin and returns all seeded rows in a fresh snapshot. Reading the last page releases that snapshot.

Run the slow expiry check explicitly.

    cargo test --locked --offline --manifest-path native/service/Cargo.toml --test inventory_expiry -- --ignored

The slow check makes a real ByteStream write and verifies that a continuation ten seconds into the lease still has its original revision and totals. It then polls the idle-pin gauge without making inventory requests, verifies release on the original 30-second deadline, and requires HTTP 410 for the expired continuation. A fresh inventory must include the acknowledged write. The test allows eight seconds of scheduling and observation slack beyond the original deadline. The continuation's timing makes a renewed 30-second deadline fall outside that allowance.

The [capacity guide](CAPACITY.md#inventory-pin-lifetime) describes the owner contract. These checks cover cursor behavior, idle release and snapshot consistency. The existing allocation workload provides separate evidence about file growth and reuse under churn.
