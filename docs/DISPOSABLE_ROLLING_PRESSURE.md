# Add one-copy large-cache capacity under pressure

An append gives new write capacity to digests assigned to the added owner.
It leaves the original owner's quota in force. Historical reads can still
use the original owner for objects written before the append. Keep that
owner and its data until you can accept misses for objects stored there.

The [Linux acceptance trial](../native/service/tests/rolling_pressure.rs)
starts two rolling edges, two action authorities and one dedicated large
CAS owner. Both edges stay at their original loopback endpoints during
the append. The owner reaches its configured byte cap with one
16,777,253-byte file and a 4 KiB stdout sidecar. An added same-profile
owner uses a separate store with the same quota.

Run from the repository root on Linux with cached dependencies. The
filesystem backing `TMPDIR` must support the [large owner and spool storage
requirements](DISPOSABLE_LARGE.md#provision-two-cas-owners-and-two-action-stores),
including `O_TMPFILE` and read-only reopening through `/proc/self/fd`.

```sh
cargo test --locked --offline --manifest-path native/service/Cargo.toml \
  --test rolling_pressure rolling_large_pressure_adds_capacity_for_moved_keys \
  -- --exact --nocapture
```

The test requires these outcomes.

| Phase | Required evidence |
| --- | --- |
| Original owner at quota | The second file and two new sidecars receive `RESOURCE_EXHAUSTED`. Publishing their incomplete action receives `FAILED_PRECONDITION` and the action lookup returns `NOT_FOUND`. The original file and sidecar stay present. |
| Both roots active after append | The old mixed action and exact file remain readable. The previously refused file writes to the added owner. A single `BatchUpdateBlobs` returns the moved sidecar with `OK` and the stationary sidecar with `RESOURCE_EXHAUSTED`, in request order. Only the added segment grows by 4 KiB. Direct owner reads check exact sidecar placement and confirm the append did not copy the historical file. The new action becomes usable. |
| Cold edge with the original owner stopped | The old action misses. The new action and its exact output remain usable. |
| Strict reopen with both original stores | Both edges return both exact actions, files and sidecars. The refused sidecar stays absent. Spool directories are empty after each shutdown. |

The test fills a configured CAS byte quota on temporary stores. Each of
the two committed payload segments is capped at 16,781,349 bytes. Temporary
upload and download files, indexes and process memory are additional.
The trial uses serial RPCs, bounded waits and six real loopback services.
It exercises neither physical disk exhaustion nor a build client.
It demonstrates no automatic reclamation and provides no throughput or
independent-host availability result.
