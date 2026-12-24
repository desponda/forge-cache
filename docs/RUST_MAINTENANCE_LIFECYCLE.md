# Rust maintenance process verification

Run the Linux lifecycle tests from the repository root with the installed Rust toolchain and cached, locked dependencies.

    cargo test --locked --offline --manifest-path native/service/Cargo.toml --test maintenance_lifecycle
    cargo clippy --locked --offline --manifest-path native/service/Cargo.toml --test maintenance_lifecycle -- -D warnings

The tests use the [shared Rust process harness](RUST_PROCESS_HARNESS.md) for owner and router processes. Stores are private temporary directories, and listeners bind on loopback. The bounded one-shot CLI runner captures exit status and diagnostics for maintenance commands. The tests need no Node or Python.

The live-owner case seeds two known objects and opens the real owner. A retaining owner and an offline eviction must both fail to acquire its lock. The payload segment must remain byte-for-byte identical. After SIGKILL, the evictable manifest still has its exact bytes. An explicit offline eviction removes it, and the owner reopens on its original port with the same identity and retained object.

The growth case seeds three owners with the independent one-to-two placement vectors `anchor` and `portable`. It checks generation one and the pinned owner identities. With only the router live, planning can read the topology while growth must fail on the action store lock. With only one owner live, growth must fail at the owner lock. Both refusals preserve placement, membership, source payloads and empty destination directories. After the live processes are killed, two children start the same grow command from a barrier. Exactly one publishes generation two. The other can encounter the held lock or reject the stale layout after publication.

The tests compare both committed topologies and the exact source and destination payloads. The old triple retains both bytestrings and the new triple contains only `portable`. A router started with the old triples must refuse the recovered placement. With all six owners reopened on their enrolled ports, the expanded router starts on its original port and the real loopback Capabilities probe must verify every pinned identity. The final inspect confirms generation two after clean shutdown.

This supplements the [maintenance wire fixture](MAINTENANCE_FENCES.md). It exercises process contention and recovery, committed topology, verified offline object reads and pinned live identity checks. Action and routed payload verification remain covered by the existing wire fixture. These tests leave power-loss durability and persistent-volume performance open.
