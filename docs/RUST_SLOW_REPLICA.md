# Rust ByteStream stall fixture

Run from the repository root on Linux with the read-fallback implementation in the tested checkout.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml --test slow_replica
```

The fixture builds the real router and starts three scripted tonic replicas on ephemeral IPv4 loopback ports. Each replica advertises a distinct identity and checks the pin on routed reads. The client asks for a range and the replicas expect whole-object reads. The fixture uses generated service bindings and controlled frame channels. The shared Rust process supervisor owns the router and retains its temporary action directory until the child exits.

- A primary sends response headers and holds its first frame. The test requires early fallback and closure of the deferred stream. Both alternative replicas report misses, so the router must retry the primary and return the exact requested range.
- A primary sends a deliberately wrong prefix and holds the remainder. The test verifies that the short first-frame deadline no longer applies. The normal peer deadline selects a backup, and the client receives only the verified range from the backup.
- A primary sends a complete, same-length object with a changed byte inside the requested range. The router emits zero bytes before falling back and returns exactly the healthy secondary's range.
- A group returns a miss, a complete corrupt object, and another miss. The read ends with `DATA_LOSS` and delivers zero bytes.
- Four stalled reads consume the transfer slots and a fifth request is refused before dispatch. Cancelling the four closes the outstanding replica bodies. Four concurrent replacements then return exact bytes.

The fixture bounds RPCs, startup, frame buffers and teardown. It checks that the router has been reaped and the fixture directory removed. It uses controlled stream states to check correctness. The existing [process suspension fixture](VERIFICATION.md#stalled-owner) continues to cover write cooldown and automatic repair. The Rust fixture does not measure latency distributions, disk stalls or independent failure domains.
