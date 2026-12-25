# Rust process lifecycle verification

The Linux integration support module in `native/service/tests/support/mod.rs` runs real Forge service children in disposable stores. It reuses the existing Rust test directory utility and adds no dependencies. Existing wire fixtures and CI entry points remain available.

Run the targeted tests from the repository root with the installed Rust toolchain and pinned dependencies.

    cargo test --locked --offline --manifest-path native/service/Cargo.toml --test process_lifecycle
    cargo clippy --locked --offline --manifest-path native/service/Cargo.toml --test process_lifecycle -- -D warnings

## Use from another integration test

Declare `mod support;`, create a `TestRoot`, and create stores with `root.store("owner-a")`. Pass commands built by `root.owner(&directory, port)` or `root.router(&actions, port, &groups)` to `root.start(command, timeout)`. Use port zero when the fixture can consume the announced address. Retain owner ports for router enrollment and restart. Command builders clear inherited environment and give the synthetic service explicit storage limits. Apply any fixture-specific environment to the returned command before launch.

Startup requires a complete announcement of at most 128 bytes. The address must be bound on IPv4 loopback. The optional inventory address follows the same rule. An announced endpoint is a process startup checkpoint. Tests can add the protocol or storage checks required for their own assertions. Early exit returns the actual status and captured output, while malformed announcements and startup timeouts trigger cleanup. A failure to spawn has no child exit status.

`terminate` sends SIGTERM using the Linux `/bin/kill` utility and returns the observed exit status if the process exits before the caller's deadline. `crash` sends SIGKILL. A timed-out SIGTERM leaves the child supervised so the fixture can choose to force a crash and verify its status. Use the explicit methods when exit code, signal or captured diagnostics are part of the test. Dropping the service requests SIGKILL when needed and waits up to two seconds. A stubborn child remains owned by the supervisor until it can be reaped. The supervisor retains the temporary directory during that time. Fixtures supervise direct children and do not rely on terminating arbitrary descendants.

The maintenance verifier passes a shared absolute deadline to `start_until`,
which caps readiness, exit and cleanup waits at the remaining time. The SIGTERM
fixture uses `start_watching_stderr` to observe the exact drain diagnostic and
checks wire GOAWAY separately. It uses `signal_terminate` to confirm delivery
before waiting for the actual exit status.

Standalone operator commands add a Linux supervisor around the fixture worker.
Its private process group includes the worker's fixture children. The
supervisor observes worker exit without reaping it, signals the group while the
worker PID is still reserved, then reaps the direct worker. Interrupts and the
shared deadline use the same cleanup path. Integration tests using the
process harness directly keep their existing direct-child lifecycle.

The supervisor uses nonblocking pipes, limits each drain so noisy output cannot starve shutdown, and keeps the last 8 KiB of raw output per stream. Its final drain is capped at 1 MiB per stream and avoids waiting for inherited pipe handles. Captured bytes are decoded lossily for failure diagnostics. The harness polls every five milliseconds while it supervises a running child. Startup and shutdown use explicit status and deadlines.

## Coverage

The lifecycle tests enroll a three-owner router, terminate it cleanly, kill one owner, verify its stored bytes, and reopen the original ports and enrolled identities. They also cover spawn failure, a bind failure after a store was opened, a silent startup, malformed and oversized announcements, noisy early exit, a process that ignores SIGTERM, and dropping a live owner. These checks exercise direct local process ownership and restart. They leave power-loss durability, persistent-volume recovery and parity with the existing wire workloads open.
