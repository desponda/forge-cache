# Diagnose a remote cache build

Start with the [first build](FIRST_BUILD.md) or keep the execution logs for
two builds of the same target in separate, fresh Bazel output bases. Keep
the inputs, flags and remote endpoint fixed. Keep logs, digests and action
names private.

A remote hit has `cacheHit: true` and the runner `remote cache hit`. A local
runner with `cacheHit: false` means the action ran locally. Confirm it was
cacheable and uploaded on the first build. Check whether its inputs or
execution settings changed. A successful build alone cannot tell you
whether a remote lookup succeeded.

## Follow one output through the cache

These commands use the local Linux layout. Set `service` to the executable,
`action_dir` to the router's action directory and `port` to the loopback
inventory port printed by a [dashboard-enabled router](CLUSTER_DASHBOARD.md).
Set `hash` to the lowercase SHA-256 of a known nonempty output.

```sh
"$service" cluster-health "$action_dir"
curl -fsS --max-time 6 "http://127.0.0.1:$port/api/lookup?hash=$hash"
curl -fsS --max-time 6 "http://127.0.0.1:$port/metrics"
"$service" repair-status "$action_dir"
```

| Observation | Next step |
| --- | --- |
| Connection failure, `UNAVAILABLE` or deadline | Check the router's gRPC address and the [owner health report](HEALTH.md). A failed probe gives a nonzero exit and a report. A map or lock failure can prevent any report. |
| A copy is `null` | The inventory is unknown. Check owner readiness, pinned identity and inventory settings. Retry against the current generation. |
| A copy is `false` | The responding owner had no matching index row. Check the other two owners and outstanding repairs. The empty object has no row. |
| All three copies are `true` | Check the action result and its other dependencies. An index row alone establishes neither payload integrity nor an action hit. |
| `RESOURCE_EXHAUSTED` | Check the affected owner's [capacity](CAPACITY.md) at its own `/api/capacity` if inventory is enabled. Look at admission pressure, remaining quota and `segmentWritable`. Request and extent limits can still block writes. |

[Router counters](MIRROR_METRICS.md) reset on restart. Sample repair status
as the router's user in the same network namespace, leaving at least one
second between samples. A zero backlog means no recorded obligations at
that revision. A lost volume can still be missing data.

## Verify the bytes

For [scrub](SCRUB.md), each standard owner needs `FORGE_PREFILL_SOURCE=1`.
Use the committed generation and the assigned group from the lookup.

```sh
"$service" scrub "$action_dir" "$generation" "$group" 128 start
```

Inspect `findings` on each successful page and follow `next_cursor` until
`done`. A transport failure can leave you without a page. Retry the same
cursor after recovery, or restart at `start` if the generation changed.
Scrub is read-only. To practice a recovery, follow the
[owner lifecycle drill](OWNER_LIFECYCLE.md).
