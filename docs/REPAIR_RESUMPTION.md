# Repair resumption after router process loss

From the repository root on Linux, run the release fixture with the locked
Rust dependencies cached.

```sh
cargo test --offline --locked --release --manifest-path native/service/Cargo.toml --test repair_contracts resumption::
```

The previous driver is available in Git at `cb86176:scripts/native-repair-resumption.mjs`.

The fixture uses a private temporary action directory and three local owners. It seeds one fully replicated blob and kills one owner. The two-ack router then acknowledges 18 distinct blobs totaling 21,033 logical bytes, spanning more than one repair page. An action result references the first and last blobs. Both surviving owners must return the exact bytes before [repair status](REPAIR_STATUS.md) reports one group with 18 pending entries and 21,033 logical bytes.

The fixture kills the router with SIGKILL while that member is still absent. The diagnostic must fail while the router is down. It then restarts the router on the same port and durable action directory with the default three-ack policy. The pending report must match the pre-crash report exactly. A presence request must return `UNAVAILABLE` even though both surviving owners hold all requested blobs. This checks strict mode with a read-only RPC.

The fixture briefly stops a second owner and verifies exact routed reads of the entire ledger and the saved action result with one owner serving. The pending report remains unchanged while the second owner is offline. The fixture restarts the second owner, verifies its copy, and brings the originally absent owner back on its original directory and port. It checks that the originally absent owner's segment contains only the seed blob before that owner returns.

After the router restarts, the client issues read-only requests and never invokes manual repair. After the original member returns, the fixture has at most 20 seconds to observe a zero queue. Intermediate reports must preserve the membership generation and have nonincreasing counts and logical bytes. The run also requires strict presence, a valid routed action result, and exact reads of all 19 blobs directly from every owner. Compare the placement and membership files with their original bytes. The entire run has a 75-second budget before child cleanup.

This checks durable repair resumption after process loss in a fixed single-host layout. Queue totals describe logical obligations. They do not measure device writes or establish power-loss durability. See [rolling owner restarts](VERIFICATION.md#rolling-owner-restarts) for two-ack behavior, and [repair load](REPAIR_LOAD.md) for foreground interference and replica lag.
