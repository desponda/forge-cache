# Cluster ByteStream range verification

The [Rust wire test](../native/service/tests/range_wire.rs) starts the real cluster router with three synthetic ByteStream replicas on ephemeral IPv4 loopback ports. The replicas advertise distinct identities and require the matching pin on each read. They share one deterministic 16 MiB payload. Their frame boundaries differ from the router's 64 KiB proof blocks.

Run from the repository root on Linux with the locked Cargo dependencies already cached.

```sh
cargo test --manifest-path native/service/Cargo.toml --locked --offline \
  --test range_wire -- --nocapture
```

The fixture sends the five reads in order over one router connection. It asserts one upstream read per client request, the exact resource name, the raw upstream offset and limit, and the sum of the payload bytes emitted on that upstream stream. It compares each client frame with the corresponding slice of the fixture input and requires successful stream completion and the exact total length.

| Case | Client offset | Client limit | Peer offset | Peer limit | Peer payload bytes | Client payload bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Cold aligned | 131,072 | 65,536 | 0 | 0 | 16,777,216 | 65,536 |
| Warm aligned | 131,072 | 65,536 | 131,072 | 65,536 | 65,536 | 65,536 |
| Warm crossing | 262,131 | 65,536 | 196,608 | 131,072 | 131,072 | 65,536 |
| Warm clipped EOF | 16,777,199 | 65,536 | 16,711,680 | 65,536 | 65,536 | 17 |
| Exact EOF | 16,777,216 | 65,536 | 0 | 0 | 16,777,216 | 0 |

In ByteStream, a limit of zero requests the remainder of the blob. The first partial read fetches the whole object so the router can authenticate it and remember block proofs. Warm partial reads request whole proof blocks at the relevant offsets. At exact EOF the router still fetches and verifies the object and returns an empty stream.

The fixture bounds readiness, each client RPC, and cleanup waits. The supervisor owns the router and its private temporary directory through process reaping. The payload counts exclude protobuf and HTTP/2 overhead. This workload covers sequential reads from healthy peers. Disk I/O, latency, proof eviction, corruption and replica outages are outside its scope.

The fixture compiled and passed Clippy for ARM64 Linux. All five cases passed on a local macOS ARM64 compatibility build using the Unix segment implementation and a scratch adaptation for the Linux-only repair-status socket. Forcing whole-object reads in that scratch build failed the warm aligned assertion with 16,777,216 upstream bytes where 65,536 were expected. All five cases also passed on ARM64 Linux 7.3.9 with the unmodified debug build.
