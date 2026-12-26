# Diagnose a remote cache build

## Compare two builds offline

Use Bazel 7 and two fresh output bases so Bazel's local incremental state
does not skip the actions you want to compare. Use the same target, flags,
inputs and remote endpoint for a warm-cache comparison. If investigating
an edit, make only that edit between the builds. For a local cache, start
with the [first build](FIRST_BUILD.md). Set `service` to the Forge binary,
`target` to the Bazel label and `remote_cache` to your trusted cache URL.
Compare the logs after both Bazel builds exit successfully.

```sh
umask 077
logs=$(mktemp -d) || exit 1
bazel --output_base="$logs/base-before" build "$target" \
  --remote_cache="$remote_cache" \
  --execution_log_json_file="$logs/before.json" &&
bazel --output_base="$logs/base-after" build "$target" \
  --remote_cache="$remote_cache" \
  --execution_log_json_file="$logs/after.json" &&
"$service" explain "$logs/before.json" "$logs/after.json"
```

The first lines count observed remote hits, disk hits, local executions,
remote executions and unknown outcomes separately in each log. A hit
requires a recognized cache-hit runner and `cacheHit: true`. For an
execution runner, an omitted `cacheHit` uses Bazel's default `false`.
Use the input changes near the top of the detail list to find source or
generated paths that differ. Changes in command or environment are shown
without values. Runner transitions appear beside the corresponding action
and do not count as action changes. Repeated identities are ambiguous.

The tool reads completed JSON execution logs locally, up to 32 MiB and
32,768 spawn records per file. It reports only recorded actions and caps
the detail list. Keep the logs and report private because target labels
and paths can be sensitive. Diagnosing a remote lookup or upload failure
requires separate Bazel or cache-service evidence.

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
