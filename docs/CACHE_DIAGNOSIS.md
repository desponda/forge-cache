# Diagnose a remote cache build

Use a fresh Bazel output base for a comparison build. Keep the same target,
inputs and `--remote_cache` endpoint, and retain the execution log privately.
For example, with an existing loopback router:

```sh
service=/path/to/forge-service
action_dir=/path/to/action-directory
router_port=9092
inventory_port=9093
owner_inventory_port=9103
log=/tmp/cache-build.json
bazel --ignore_all_rc_files --batch --output_base=/tmp/cache-build-one build \
  --noenable_bzlmod --repository_disable_download --noshow_progress --color=no \
  --noexperimental_remote_cache_async --remote_download_outputs=all \
  --execution_log_json_file="$log" \
  --remote_cache="grpc://127.0.0.1:$router_port" //:target
```

Run the same command with a different `--output_base` and log path for a
second build. Check the execution log's `cacheHit` and `runner` fields for the
target action: `true` with `remote cache hit` is evidence of a hit; `false`
with a local runner is a miss. A successful build alone does not show that the
remote cache served the action. Keep logs and action names private.

## Separate the failure cases

| Observation | What it tells you | Next check |
| --- | --- | --- |
| Local runner and `cacheHit: false` | This action ran locally; it is a cache miss, not proof of an outage. | Confirm the action is cacheable and the command used the intended `--remote_cache` endpoint. Compare a second fresh output base with the same inputs. |
| Bazel reports a connection failure, `UNAVAILABLE` or deadline | The client could not complete the remote call. | Run `"$service" cluster-health "$action_dir"`. Inspect each owner's `status` and the group's `status`; also check that the router is listening on the configured gRPC port. |
| Dashboard copy is `false`, `null`, or payload verification fails | `false` means absent from an answering owner's inventory range; `null` means unknown. A complete inventory view still does not verify bytes. | Check `complete`, then use `scrub` for a bounded full-payload check. Treat `NOT_FOUND` as missing and `DATA_LOSS` as corrupt. |
| Write returns `RESOURCE_EXHAUSTED` | The request was refused; this can be temporary admission pressure or a storage limit. | Read each owner's `/api/capacity` report. Compare `admission.*.used`, `remaining` and `limit`; `segmentWritable: false` means writes are fenced pending recovery. Positive remaining capacity does not rule out request or extent limits. |

The owner capacity endpoint is available only when that owner was started
with `FORGE_INVENTORY_PORT` set. Query the affected owner directly, using its
printed loopback inventory port:

```sh
curl --fail --silent --show-error \
  "http://127.0.0.1:$owner_inventory_port/api/capacity"
```

For router repair obligations, run `"$service" repair-status "$action_dir"`
as the same user, on the router host and in its network namespace. Its
`entries` and `logical_bytes` are queued obligations at a sampled revision;
zero does not prove every replica is present or intact.

`cluster-health` exits zero only when every group has three responding,
identity-pinned owners. It prints its JSON report and exits nonzero when an
owner is unavailable, mismatched or the topology cannot be read. Capability
health is a point-in-time check, not a payload check.

For an inventory-enabled router, use the loopback listener printed as
`inventory=` at startup:

```sh
curl --fail --silent --show-error --max-time 6 \
  "http://127.0.0.1:$inventory_port/api/cluster?group=0"
curl --fail --silent --show-error \
  "http://127.0.0.1:$inventory_port/metrics"
```

On `/api/cluster`, inspect `complete` and each row's `copies` array in owner
order. Pages are bounded and describe one point-in-time group; restart a walk
after membership or owner changes. Router metrics are process-local counters,
reset on restart. They can show mirror attempts, deadline failures, skipped
calls and repair activity, but do not prove full payload integrity or device
writes. `repair-status` reports durable repair obligations, not a count of
missing or corrupt objects.

To verify content, run a read-only scrub page against the committed generation
and group. Set `generation` to the value printed by `cluster-health`:

```sh
generation=1 # replace with the value reported by cluster-health
"$service" scrub "$action_dir" "$generation" 0 128 start
```

Replace `1` with the actual generation. Scrub requires `FORGE_PREFILL_SOURCE=1`
on each standard owner and must be enabled before the check. A successful
scrub report includes `findings`; inspect `missing_ports` and `corrupt_ports`. A transport,
timeout or unavailable-owner error produces no report or continuation. Save
the cursor and retry after recovery. Scrub does not repair data. Keep all
diagnostic listeners on loopback and do not share raw inventory, digests,
action names, logs or capacity paths outside the trusted environment.

See [cluster health](HEALTH.md), [dashboard views](CLUSTER_DASHBOARD.md),
[scrub](SCRUB.md), [owner capacity](CAPACITY.md), and
[mirror metrics](MIRROR_METRICS.md) for response fields and limits.
