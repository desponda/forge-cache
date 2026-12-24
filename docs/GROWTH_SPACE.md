# Native multi-generation growth and reclamation

`native/service/examples/growth-space.rs` replays three 256 KiB generations through the real native `Store` under a 512 KiB payload limit. A 256 KiB anchor remains live. Each replacement first attempts an append at full capacity and requires `StorageFull` with unchanged segment/index observations and no visible object. It then reopens the store, evicts the prior generation from the historical tail, checks that exactly 256 KiB was reclaimed, retries the generation, and verifies exact bytes. The final store is audited and reopened again.

## Reproduce on Linux

From the repository root, with the locked Rust toolchain and dependencies available:

```sh
cargo run --offline --locked --release --manifest-path native/service/Cargo.toml --example growth-space
```

The example accepts no arguments. It emits JSON Lines with a fixed base seed `0x7e3a828502011989`; each generation reports its derived seed. It uses one private temporary directory and removes it on exit. The fixed payload, object and part limits bound each run. No extra dependencies or network access are needed.

Each generation row reports logical bytes transferred and local segment/index file observations. Reclamation rows report segment file length and allocated blocks before and after the historical eviction, plus index and segment observations afterward. The final row reports cumulative transferred bytes versus live logical bytes. `allocated_bytes` is `st_blocks * 512`; it is filesystem allocation metadata, not device writes, controller amplification, or durability evidence. A successful `Store::evict` tail trim demonstrates this fixture's storage behavior only; it does not model concurrent service traffic or crash timing.

Expected invariant checks are built into the executable: two objects fit the byte quota, the next generation fails closed without changing either file observation, the old object is absent after reclamation, live objects match byte-for-byte, audit totals equal the live generations, and the final reopened store returns exact content. Any violated check exits unsuccessfully.

No Linux runtime result is recorded in this guide yet. The cross-target compile check on the development host establishes that the example type-checks for Linux; run the command above on Linux before citing allocation values or using this fixture for capacity planning. Preserve its JSON output with environment and filesystem details when recording a run.
