# Diagnose a remote cache build

## Compare two builds offline

Use Bazel 7 and two fresh output bases so Bazel's local incremental state
does not skip the actions you want to compare. Use the same target, flags,
inputs and remote endpoint for a warm-cache comparison. If investigating
an edit, make only that edit between the builds. For a local cache, start
with the [first build](FIRST_BUILD.md). Set `service` to the `forge-service` binary,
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

The `Action identities matched` count requires the same unique structural
key and the same recorded action digest in both logs. Each digest must
have a lowercase SHA-256 hash, the `SHA256` algorithm and a positive
canonical decimal size. A repeated hash in either log excludes the match
even if the other row lacks a usable key. Compare the count with the
expected action roster when checking a [partial migration](../test/team-workspace/MIGRATION.md).
Check runner outcomes and materialized output bytes separately.

The tool reads completed JSON execution logs locally, up to 32 MiB and
32,768 spawn records per file. It reports only recorded actions and caps
the detail list. Keep the logs and report private because target labels
and paths can be sensitive. Diagnosing a remote lookup or upload failure
requires separate Bazel or cache-service evidence.

## Weight remote hits by reference execution time

Use the same Bazel 7 version, target, inputs and build configuration in
both runs. Use a trusted cache endpoint so Bazel records an action digest.
The reference forces local execution and can seed the cache. The candidate
reads from the cache. Reuse `service`, `target` and `remote_cache` from
the steps above, with a fresh private log directory.

```sh
umask 077
logs=$(mktemp -d) || exit 1
for phase in reference candidate; do
  case "$phase" in
    reference) accept=false; upload=true ;;
    candidate) accept=true; upload=false ;;
  esac
  bazel --output_base="$logs/base-$phase" build "$target" \
    --remote_cache="$remote_cache" --remote_executor= --disk_cache= \
    --remote_accept_cached="$accept" --remote_upload_local_results="$upload" \
    --noexperimental_remote_cache_async --remote_download_outputs=all \
    --execution_log_json_file="$logs/$phase.json" || exit 1
done
"$service" explain --weighted "$logs/reference.json" "$logs/candidate.json"
```

The reference must record a successful, remotely cacheable local spawn
with a positive `metrics.executionWallTime`. The report matches the
spawn identity and exact logged SHA-256 action digest, including size.
It corroborates the digest with the recorded command, environment, input
paths and SHA-256 digests or symlink targets, tool flags, platform
properties, and timeout. Duplicate environment names or input paths and
malformed selected fields leave an action unscored. An omitted tool flag,
link target, platform, or timeout uses the Bazel default. The report uses
only these selected fields from trusted logs. Use separate checks for
execution environment equivalence and cached output integrity.

A repeated key or digest, changed action, missing evidence, or unknown
candidate outcome leaves the reference action unscored. A candidate
remote hit requires both the remote cache runner and `cacheHit: true`.
Matched executions and disk hits contribute to the weight denominator
and earn zero remote-hit weight.

Each declared output path must have a single claimant in each log.
A shared path excludes the entire action, including a multi-output
action. Failed, canceled and unkeyed rows can still claim paths in
`listedOutputs`. A reference overlap contributes to `ambiguous_output`
and removes its weight from the eligible time. A candidate overlap
contributes to `ambiguous_candidate` and leaves the eligible reference
time intact. The checker compares exact declared paths and caps each log
at 100,000 output claims.

The `forge-explain-weighted-v1` JSON report includes reference and
candidate record counts, matched actions, matched remote hits, and
exclusion counts. Candidate remote-hit records include unscored
observations, for example a hit on a changed action. Nanoseconds are
exact decimal strings. The two rates are rounded down to parts per
million and are null when their denominator is zero.

| Rate | Numerator | Denominator |
| --- | --- | --- |
| `matched_reference_time_coverage_ppm` | Reference execution time of all matches | Reference execution time of all eligible actions |
| `matched_weighted_remote_hit_rate_ppm` | Reference execution time of matched remote hits | Reference execution time of all matches |

Check both rates together. A high hit rate at low coverage describes a
small share of eligible reference execution time. Summed local execution times can
overlap. Use separate evidence for build wall time, worker CPU, endpoint
attribution and spend. The report omits paths, action digests, labels,
arguments and environment values.

### Compare two logs against one reference

Use one local execution reference and two completed measurement logs from
the same workload and client settings. Use fresh output bases. Keep any
warmup, failed run, or rollback log separate from the measured arm.

```sh
"$service" explain --weighted-compare "$reference" "$baseline" "$candidate"
```

The JSON report has schema `forge-explain-weighted-comparison-v1`. The
`baseline` and `candidate` sections report their matches, exclusions and
verified remote-hit share of eligible reference time. Missing, changed and
ambiguous actions earn no hit weight. `paired` uses only actions that match
the reference in both arms. Each arm's paired hit rate divides its matched
remote-hit time by that same paired reference time. The signed delta is
the candidate's paired remote-hit reference time minus the baseline's,
in decimal nanoseconds. Empty denominators and an empty paired delta
are `null`. Read the paired rate with its coverage of eligible reference
time. Each log has the existing 32 MiB and 32,768-record limits.

#### Worked example

The offline fixture assigns three actions different local execution times.

| Action | Reference execution | Baseline | Candidate |
| --- | ---: | --- | --- |
| Compile | 6 s | Remote hit | Local execution |
| Link | 3 s | Local execution | Remote hit |
| Package | 1 s | Disk hit | No record |

Both arms record one remote hit. On the shared 9 s of reference time,
the baseline covers 6 s and the candidate covers 3 s. Paired coverage is
900,000 ppm of the 10 s eligible reference. The two paired hit rates are
666,666 and 333,333 ppm, rounded down. The exact signed delta is
`"-3000000000"` ns. Swapping the arms leaves coverage unchanged and
reverses the delta. The unpaired package action contributes no paired
weight. Across all eligible reference time, verified remote-hit shares
are 600,000 ppm for baseline and 300,000 ppm for candidate.

```sh
cargo test --offline --locked --jobs 1 --manifest-path native/service/Cargo.toml \
  --test explain_build explain_weighted_compare_uses_one_reference_and_three_logs
```

Check build exit status and verify outputs separately before interpreting
a report. An absent candidate row leaves the outcome unknown. Actions
absent from the reference have no weight. A failed row can
contain a hit marker, but earns no hit credit. The comparison cannot
diagnose upload rejection or admission, establish a complete download,
or show whether a miss was uploaded successfully. Reference action wall
times can overlap. Build elapsed time, prices and spend require separate
observations.

## Explain a known output digest

Use the lowercase SHA-256 and exact decimal byte size recorded in the
after log's `actualOutputs`. Keep the two completed execution logs local.

```sh
forge-service explain --output "$SHA256" "$SIZE" before.json after.json
```

This mode writes one `forge-explain-output-v1` JSON object. It finds a
unique output occurrence in the after log, then matches the same action
identity in both logs. Missing or ambiguous producers cause a nonzero
exit. The report compares the selected output with the digest recorded
for the same output path in the before log. `output_changed` is null
when that digest is unavailable. A different output with zero recorded
input changes leaves the cause unknown. Each input addition, removal or
change includes its recorded SHA-256 and byte size on each applicable side. A null digest
means that side is absent or lacks a usable SHA-256 digest. Null change
counts mean the logs lacked comparable input lists. Output and input
sizes are decimal strings. The report includes at most 48 changes and
omits paths, labels, command arguments and environment values.

These observations describe the two logs. They do not establish why a
remote request missed, whether the output was published, or where a
verified copy is available.

### Check the producer action in a shared catalog

The `forge-explain-output-v1` report adds top-level `before_action` and
`after_action` fields.
Each is `null` or an action identity of the form
`{"sha256":"<lowercase SHA-256>","size":"<canonical decimal>"}`.
The before value comes from the matched producer in `before.json`; the
after value comes from the selected producer in `after.json`. They identify
actions, not the selected output in `output`.

A non-null value requires one canonical action digest on the correct
producer and passing all-log uniqueness checks. Duplicate or ambiguous
claims are not resolved by choosing a row; `null` means no unique identity
was established for that side, not that the action or output is absent.
Missing or ambiguous output producers still cause a nonzero exit and no
report. Older binaries may omit both fields entirely; absence is not JSON
`null`, so rerun the command with a binary that emits them.

To check an identity in shared-catalog metadata, match both its `sha256`
and `size` against rows from the `actions` inventory. Use the original
bootstrap file and its enrolled acknowledgement setting:

```sh
FORGE_MIRROR_ACKS="$ACKS" "$service" quorum-inventory "$CONFIG" actions 16 -
```

Follow exact `next_cursor` values to finish that pinned scan. Restart from
`-` after a CONFIG change, compaction, or invalid cursor, and do not mix
pages from separate scans. See the [inventory guide](QUORUM_INVENTORY.md)
for paging rules. A matching row is catalog evidence only: inventory does
not read replicas or prove that a download succeeds.

For a minimal generated-input example, add these rules to a disposable
workspace and create a source file named `message.txt`:

```starlark
genrule(
    name = "prepare_message",
    srcs = ["message.txt"],
    outs = ["prepared.txt"],
    cmd = "cat $(location message.txt) > $@",
)

genrule(
    name = "report",
    srcs = [":prepared.txt"],
    outs = ["report.txt"],
    cmd = "(printf 'report: '; cat $(location :prepared.txt)) > $@",
)
```

Build `//:report` with the two fresh output bases from the comparison
above, editing `message.txt` between builds. In the after build's output
base, find `report.txt` under `bazel info bazel-bin`. Use `sha256sum`
and `wc -c` on that file for the selector. Expect one changed input
and `output_changed: true`. The prefix gives the report a digest
distinct from the generated input.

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
