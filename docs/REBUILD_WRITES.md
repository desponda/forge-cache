# Measure large-owner recovery writes

During a shared large-owner replacement the coordinator scans receipt
pages in order. Within one page it can group up to sixteen positive-size
receipts for the selected triple, up to 1 MiB total. A single object or
one larger than that budget follows the streaming path. Growth and
standard-owner recovery keep their own copy rules.

Each member's capabilities and the worker claim are checked after pacing
and stream admission. A group can supply bytes only from verified
survivors. An exact survivor miss invokes ordinary scalar recovery for
that item. A transport or integrity error stops the worker. A missing
candidate copy is eligible for upload only after both survivor checks.
A complete candidate copy needs no write.

A group holds at most 1 MiB of source bytes while collecting missing
candidate copies. The transaction checks the current CONFIG and worker
again after acquiring unary admission. The coordinator issues a single
pinned BatchUpdateBlobs and requires one successful acknowledgement with
the exact digest and size per requested item in order. The candidate
must serve every restored item for a fresh full read and digest check.
Only then does the worker add the group to its coverage. A partial or
ambiguous write stops the command. Resuming under a new claim starts
from actual receipts and freshly verified copies. No individual write
is blindly retried.

## Check the copy path

From `native/service` on Linux run the group size, typed pin, read,
reply and deadline fixtures, then run the real three-voter trial with
trusted local etcd and etcdctl paths in `FORGE_TEST_ETCD` and
`FORGE_TEST_ETCDCTL`.

```sh
cargo test --locked --offline --features guest-lab --bin forge-service -- \
  rebuild:: rebuild_large rebuild_page
cargo test --locked --offline --features guest-lab --test quorum_pool \
  -- --ignored --test-threads=1 rebuild_many::
```

The live fixture uses the initial two-acknowledgement catalog. It checks
that replacement leaves its receipt policy unchanged. The corpus includes
33 small blobs and one above the group budget.
It compares exact receipts across owner loss and verifies restored
payloads against the new pin before and after strict reopen. Measure
whole-device work across an isolated rebuild before estimating cost.
