# Local cluster edges

## Live edges

Use `forge-service cluster-live-edge ACTION_DIR PORT AUTHORITY_PORT`
for an independent read endpoint that can stay connected during
[online expansion](LIVE_GROWTH.md). Run it on the same Linux host as
the authority with the same user and action directory. Use an enrolled
standard cluster. Set the same `FORGE_MIRROR_ACKS` value on both
processes and leave `FORGE_EDGE_REPAIR` off. Give the authority a
fixed port. Once it is listening, start each edge on a separate port.

```sh
"$service" cluster-live-edge "$ACTION_DIR" 9094 9092
"$service" cluster-live-edge "$ACTION_DIR" 9095 9092
```

Point clients at either endpoint. Each edge reads immutable payloads
directly while the placement is stable. It forwards writes, actions,
presence and upload status to the authority. During a placement switch
the authority can also handle reads. Plan for that temporary load.
Existing clients can keep their connections across repeated appends.
If an edge missed an append and its local confirmation is absent, it
can hold a placement lease for a live check of up to two seconds.
That can outlast the next append's one-second lock budget. Inspect
the generation and retry after the check completes. Cold readers
waiting for the same refresh can also time out and retry.
The [handoff decision](decisions/0016-live-edges.md) explains the
locks and the confirmation stored beside membership.

If the authority stops, leave the edge running. It can still read
confirmed immutable data. A missed update without a matching local
confirmation, a busy placement, a new edge, and all delegated calls
need the authority back on its original port. Restart edges after
an offline rebuild or a change of acknowledgement policy. If the
action directory or base placement changed, restore the intended
namespace before reconnecting. To roll back, send clients to the
authority and drain the edges.

## Static edges

The remaining instructions apply to static edges.


`forge-service cluster-edge ACTION_DIR PORT AUTHORITY_PORT` adds a cache endpoint on the same Linux host as an enrolled cluster. Both listeners are on IPv4 loopback. The edge reads the committed placement and pins the owners in that generation. It holds a shared placement lock until exit and opens no action or payload store. CAS calls go directly to the selected owners. All ActionCache calls go to the original authority, pinned to the action directory and generation.

## Start and verify

1. Use the same edge-capable service build for the cluster and its edges. Give the authority a fixed port. Start the standard non-retaining owners on their reserved ports and in their original private directories. On a fresh cluster, start all owners before the first authority launch so it can enroll them. For a legacy layout, follow [explicit enrollment](VERIFICATION.md#replacing-a-mirror).
2. Start the authority with the exact group list in committed order. Wait for its address line, then start the edges. Use the same existing action directory as the authority.

   For one enrolled triple on ports 9101–9103, run each serving command in a separate supervised process on the same host. Set `service` to the service executable and `ACTION_DIR` to the existing authority directory.

   ```sh
   "$service" cluster "$ACTION_DIR" 9092 9101,9102,9103
   "$service" cluster-edge "$ACTION_DIR" 9094 9092
   "$service" cluster-edge "$ACTION_DIR" 9095 9092
   ```

3. Use distinct free ports for the authority, owners and edges. An edge accepts `0` for its listen port and prints the selected address in the same format as `cluster`. Point trusted local Bazel clients at one edge with `--remote_cache=grpc://127.0.0.1:9094` or the actual printed address. Check the owner identities with `"$service" cluster-health "$ACTION_DIR"`. On each edge, verify a known CAS blob by digest and bytes, and independently fetch a known action result. Owner health can remain full during an authority outage.

By default edges require all three acknowledgements for a CAS write. Leave `FORGE_MIRROR_ACKS` unset for strict edges. Setting it to `2` on an edge requires explicit repair support on both processes. The existing opt-ins `FORGE_CLUSTER_PARALLEL=1` and `FORGE_CLUSTER_READ_FALLBACK=1` affect scheduling only. Use separate process environments for owner settings and edge settings. See [replica limits](REPLICA_BOUNDS.md) and [read fallback](READ_FALLBACK.md).

## Degraded writes during owner restarts

On an enrolled local cluster, start the authority with `FORGE_MIRROR_ACKS=2 FORGE_EDGE_REPAIR=1`. Start each participating edge with both settings and the same authority directory and port. Wait for the address announcement. An edge checks the live repair service before accepting clients. Strict edges can coexist. Keep both options unset on storage owners.

For each affected group, two owners must acknowledge and the authority must durably record the missing copy before the edge can acknowledge the write. This covers ByteStream writes and valid BatchUpdateBlobs items. A mixed batch can have partial immutable effects if the RPC fails. Retry the same bytes. A degraded QueryWriteStatus needs a matching pending obligation. It never creates one. After convergence, normal status checks use all three copies.

If the authority stops, already running edges can continue fully replicated CAS writes. Degraded writes and degraded status confirmations fail while it is unavailable. Restore the same authority with the original settings. Inspect `repair-status` and verify returned copies on the recovering owner. A lost response can leave an obligation even though the client saw an error. Replay is idempotent. To roll back, restart participating edges in strict mode first, restore owners and let the backlog drain, then disable edge repair at the authority.

See [the acknowledgement decision](decisions/0012-edge-repair.md) for resource and failure limits.

## Restart and failure

| Event | Behavior and recovery |
| --- | --- |
| Authority stops | Existing edges continue CAS while the required pinned owners are healthy. ActionCache returns `UNAVAILABLE`. New edges require the live authority at startup. Restart the same edge-capable authority on its original port with the same action directory and group order. Edges at that generation can stay running. Verify an action hit after restart. |
| Another listener takes the authority port | Existing edges reject that listener for ActionCache, including a different authority at the same generation. Restore the original authority and verify an action hit. |
| Owner is unreachable or pinned to the wrong store | Verified CAS reads may use another healthy copy. Strict CAS writes and three-member presence and status checks can fail. A failed write may still leave immutable copies on some owners. Restore the correct directory on the original port, check owner identity, and verify presence and bytes before retrying. Keep an unexpected owner offline until its directory assignment is understood. |
| Edge stops | Its placement lock releases when the process exits. Restart it with the live authority and the same enrolled directory. If it used port `0`, update the client endpoint. Other edges and the authority can continue serving their clients. |

## Grow or replace owners offline

1. Record the current generation, group order, ports, owner directories and quotas with `"$service" inspect-cluster "$ACTION_DIR"` and your deployment configuration. Reserve the new triple's ports across all roles. Follow [weighted growth](VERIFICATION.md#weighted-growth) to plan the append. Optional [live prefill](VERIFICATION.md#live-prefill) stages data while serving and leaves the committed placement fixed.
2. Quiesce clients and drain all edges with SIGTERM. Wait for every edge to exit and for any supervised restart loop to be disabled. Then stop the authority, maintenance workers and the owners required by the offline operation. Stopping the authority alone leaves edges able to write CAS and to block an exclusive placement lock.
3. Run `grow` with the current owner directories in committed port order followed by three fresh directories. For a prefilled triple use `finish-growth` with its staged directories. For permanent owner loss use the [mirror replacement procedure](VERIFICATION.md#replacing-a-mirror) with all edges stopped.
4. Inspect the committed generation before restarting, including after a failed command or report. Keep the original and destination directories until the outcome is known. Start all owners on their committed ports, start the authority with the recovered group list, then start new edge processes. Check direct owner health, strict writes, verified CAS bytes and a known action hit through each edge before resuming clients.

For an edge-only rollback, point clients at the healthy authority and drain the edges. This does not require a placement change. Before rolling back the authority binary, stop all edges and check compatibility with the current action index and membership generation. After committed growth, keep the expanded layout. Restoring an older membership file or starting the old port list can strand data or fail the authority's membership check. Recover or restore the authority and owners as a consistent set under the [membership recovery procedure](MEMBERSHIP_RECOVERY.md).

## Capacity and rollout boundary

The transport budgets are per process. With `E` edges and parallel waves enabled on `P` of them, the summed edge ceilings are `4E + 2P` outbound upload slots, `4E + 5P` outbound unary slots, `8E` outbound Read slots, `4E` active transfer slots and `16E` transfer waiters. All shards inside one edge share its pools. Size the authority's own transport and ActionCache work separately. Each edge adds owner connections and potential contention on the same owners and volumes. These counts are admission limits. Measure retained bytes, RSS, descriptors, owner queuing and latency separately. See [replica transport bounds](REPLICA_BOUNDS.md).

All copies and the only ActionCache authority still share one host. The directory and generation pin is a trusted-local fence. Cross-host durability, authenticated peers, online placement changes, and sustained capacity and recovery measurements remain production gates. Verify the restart and wrong-listener cases, CAS bytes and strict acknowledgement during an authority outage, and growth refusal while any edge holds the shared lock on the integrated Linux build. See [production requirements](PRODUCTION.md).

Authority restart with live edges requires reopening enrolled placement under a compatible shared lock while still taking exclusive ownership of the action store. A binary that takes the placement lock exclusively on every startup needs all edges stopped first.
