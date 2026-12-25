# Multi-shard outage matrix

Run the Rust integration test on a trusted Linux host. Cargo builds the service for the selected profile. Use release mode to match the historical manual workload, or omit `--release` for a debug correctness run. Set `TMPDIR` to select the test filesystem. [Matrix test](../native/service/tests/cluster_matrix.rs)

```sh
cargo test --locked --release --manifest-path native/service/Cargo.toml \
  --test cluster_matrix -- --exact four_group_matrix --nocapture
cargo test --locked --release --manifest-path native/service/Cargo.toml \
  --test cluster_matrix -- --exact two_group_matrix --nocapture
```

The four-group case matches the historical default and starts 12 owners. The two-group case starts six. Omit the test-name filter to run both widths serially. Each width tests the default three-ack router first and a fresh two-ack router second, with fresh private stores for each policy. Payloads are synthetic. An independent digest rule determines initial placement. The final audit reads every owner directly.

## Expected outcomes

| Fault | Three acknowledgements | Two acknowledgements |
| --- | --- | --- |
| One owner stopped in each of groups 0 and 1 | Mixed writes and cross-group action updates return UNAVAILABLE. Existing blobs and actions remain readable. | The mixed batch and a new action referencing its outputs succeed. Both surviving owners in each affected group have the exact acknowledged bytes. |
| A second owner stopped in group 0 | The faulted group's writes, presence RPC and action update fail. The old action and its output bytes remain available. | The same operations fail closed. The last available owner can still serve the earlier acknowledged outage writes. |
| The two stopped group 0 volumes serve on each other's pinned ports | Both wrong identities are refused. | Both wrong identities are refused, so they cannot count toward two acknowledgements. |
| Original owners rejoin | All acknowledged blobs remain available at their three intended owners, and a fresh mixed batch succeeds. | The previously absent outage copies appear without client retries or repair commands. A fresh mixed batch succeeds and all acknowledged copies are verified. |

The mixed batches cross group boundaries and include a duplicate digest. The fixture checks reply order and byte equality, exercises a digest with mismatched write bytes, and checks a never-written digest. It records exact partial copies of refused batches on reachable eligible owners. After rejoin, the final audit requires those copies and checks for unexpected copies on every owner. It also checks placement and integrity for acknowledged digests and absence of the invalid and never-written fixtures. While the failed owners are still unavailable, [repair status](REPAIR_STATUS.md) must match exactly the independently tracked degraded acknowledgements by group, count and logical bytes.

The swap test writes a canary directly to one of the wrong listeners. The [health probe](HEALTH.md) must report `identity_mismatch` for both swapped ports. The fixture reopens the original authority to establish fresh router connections, verifies that the router cannot read the canary and requires the routed write to return the owner's `wrong storage member` refusal. The attempted write is absent from both wrong volumes, and a denied action update leaves the previous value available. After correct identities return, the router can read the canary. This exercises pinned identity enforcement, which does not distinguish a byte-for-byte clone of an enrolled volume.

At width four, groups 2 and 3 serve fresh control batches as owners rejoin and during each round of direct recovery reads. At width two, the test restores group 1 first and uses it as the control during group 0 recovery. Direct reads check exact bytes and do not schedule repair. Recovery polls have a 20-second budget and each policy has a 65-second run budget. The fixture uses at most 13 concurrent child processes, tests a small bounded set of immutable digests, and reaps processes before removing temporary stores.

With `--nocapture`, each width prints one `forge-matrix-v1` JSON row alongside the Cargo test output. It contains one case per policy. For each completed case, `verifiedCopies` equals three times `acknowledgedDigests`. `verifiedAbsences` counts absent keys checked on every off-placement owner plus the two absent fixtures checked everywhere. `deniedAudit` counts refused digests and their verified partial copies and absences separately. `healing.controlWrites` counts fresh acknowledged control digests during startup and recovery polls. Counts can vary with the number of polls. An unsuccessful case retains its phase and available evidence and exits nonzero.

This is a loopback correctness fixture for process loss and identity swaps. It does not characterize latency, independent disk failure, host loss, network partitions or queue saturation. See [rolling restarts](decisions/0009-rolling-restarts.md) and the [production gates](PRODUCTION.md#evidence-required-before-release).
