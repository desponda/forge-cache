# Native multi-generation growth and reclamation

`native/service/examples/growth-space.rs` replays three 256 KiB generations through the real native `Store` under a 512 KiB payload limit. A 256 KiB anchor remains live. Each replacement first attempts an append at full capacity and requires `StorageFull` with unchanged segment/index observations and no visible object. It then reopens the store, evicts the prior generation from the historical tail, checks that exactly 256 KiB was reclaimed, retries the generation, and verifies exact bytes. The final store is audited and reopened again.

## Reproduce on Linux

From the repository root, with the locked Rust toolchain and dependencies available:

```sh
cargo run --offline --locked --release --manifest-path native/service/Cargo.toml --example growth-space
```

The example accepts no arguments. It emits JSON Lines with a fixed base seed `0x7e3a828502011989`. Each generation reports its derived seed. It uses one private temporary directory and removes it on exit. Version 2 checks the Gear splitter's part counts of 3, 5, 7 and 3 across the anchor and three generations and rejects any shared or repeated chunk. The part quota covers all 18 parts. At each attempted replacement, the fixture checks that the three-object limit and part quota could accept the candidate while the 512 KiB byte quota is full. No extra dependencies or network access are needed.

Each generation row reports logical bytes transferred and local segment/index file observations. Reclamation rows report segment file length and allocated blocks before and after the historical eviction, plus index and segment observations afterward. The final row reports cumulative transferred bytes versus live logical bytes. `allocated_bytes` is `st_blocks * 512`; it is filesystem allocation metadata, not device writes, controller amplification, or durability evidence. A successful `Store::evict` tail trim demonstrates this fixture's storage behavior only; it does not model concurrent service traffic or crash timing.

Two objects fill the byte quota. Both replacement attempts must fail closed without changing either file observation. The existing objects must still match byte-for-byte. Each historical eviction must reduce the segment length from 512 KiB to 256 KiB and remove the historical object. The final audit must find six parts and 512 KiB, and the reopened store must return the exact bytes of the anchor and the third generation. Any violated check exits unsuccessfully.

The first ARM64 Linux run of version 1 stopped after admitting the anchor. The anchor consumed the entire three-part quota, so the next put returned `StorageFull` before the segment reached the intended byte limit. Version 2 keeps the original payloads and raises the part quota to isolate byte pressure. Version 2 passed in release mode on ARM64 Linux 7.3.9 with tmpfs. Each eviction recovered 262,144 bytes. The final audit found six parts across two live objects.
