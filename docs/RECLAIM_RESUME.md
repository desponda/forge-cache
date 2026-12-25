# Reclaim recovery after process loss

This fixture exercises [batch reclamation](RECLAIM_BATCH.md) across a page boundary and retries with both supported commands. It uses a six-owner weighted cluster with synthetic data in fresh temporary directories. Run from the repository root on Linux with the locked Rust dependencies cached. Extract the JSON record after the test passes.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml \
  --test reclaim_lifecycle resume:: --show-output > reclaim-resume.log &&
sed -n '/^{.*"fixture":"reclaim-resume-v1"/p' reclaim-resume.log > reclaim-resume.jsonl &&
test "$(wc -l < reclaim-resume.jsonl)" -eq 1
```

Use the default debug profile for the commit checkpoint. Set `TMPDIR` to the filesystem under test. The fixture runs two interruptions in one cluster against different enrolled source directories. It performs cleanup between phases and shuts down the healthy servers normally. Only the interrupted reclaim command is intentionally killed.

## Interruption and retry

Seed one triple with 132 objects and append a weight-two triple. The placement oracle uses the independently sorted rank cutoff for partition assignment. Four historical digests move to the new triple. Their digest order is one early victim, 128 retained objects, then three late victims. The original shared 256 KiB chunk has one reference per object. Each object adds one private 4 KiB chunk.

For each source, perform a successful one-victim apply and keep its real continuation cursor. Preview one batch page from that cursor. Require 128 visited rows, no victims, and a cursor at the last retained digest. Start batch apply for two pages from the same input cursor. The existing debug checkpoint creates a regular file after the first removal commits and waits for stdin. Keep stdin open and poll for the complete marker with a deadline. The checkpoint must name the first late victim. Reclaim can only reach that digest on its second page. While it is paused, a competing invocation must fail to acquire the placement lock. The supervisor sends `SIGKILL`, reaps the child, verifies the exit signal and drains the remaining output. The fixture requires empty stdout from the entire interrupted invocation.

On reopen, require both the early victim and the checkpointed victim to be absent from the source. The remaining two historical objects and each retained object must still be present. Verify all object keys, sizes, parts and capacity totals for the interrupted source, and verify the exact current copies on each of the three destination owners. Restart the router and check the exact action outputs, stdout dependency and exit code, then read their objects through it.

Retry using the cursor supplied to the killed invocation. The one-page retry must first visit all 128 retained rows and then remove the two remaining victims from its next page. The batch retry must perform both pages in one invocation with one source audit. Both retries report exactly the two outstanding victims and reach the end. A further batch retry from the same input must find no victims. Final checks compare exact inventories and payloads on all six owners, read the action again after restart, and compare the placement and member files byte for byte.

## Space accounting

The fixture constructs the expected original segment bytes independently from the known write order. The checkpointed victim occupies the final private chunk. Both the original payload bytes and the 802,816-byte segment must remain after the kill and after retry. The source inventory must show a 4,096-byte unpublished tail after the kill and an 8,192-byte tail after retry. Once retry is complete there are also 8,192 bytes of interior gaps.

Run separate trim and compaction commands after checking the recovered inventory. Trim must shorten the segment by 8,192 bytes. Compaction must relocate 8,192 live bytes into the interior gaps and shorten it by another 8,192 bytes. The final 786,432-byte source segment contains the shared chunk and all 128 retained private chunks, with zero gaps or tail bytes.

The JSONL record includes the recovered and final inventories, action result, and sampled segment and index file lengths and allocated bytes for both retries. Allocated bytes come from file block counts in 512-byte units. Filesystem allocation and redb growth can differ from segment length changes. The fixture checks the exact segment bytes and lengths and records allocated blocks independently. The block counts do not measure device writes or guarantee immediately reusable volume space. This tests process loss after an acknowledged metadata commit. Power interruption during sync and recovery on an intended Linux storage class still require separate evidence.

## Historical Linux verification

This run used the Node driver available in Git at
`87631c4:scripts/native-reclaim-resume.mjs`. It used Linux ARM64 7.3.9, four virtual CPUs, 4 GB RAM, tmpfs and Node 24.24.0. The debug fixture stopped on page two after a durable deletion. Both retries recovered 130 objects, 798,720 segment bytes and a 4,096-byte gap. Both preserved action results and exact payloads before trim and compaction.
