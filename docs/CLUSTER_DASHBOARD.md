# Local cluster dashboard

Inspect storage capacity, owner indexes, router RAM cache and the local action index from the
cluster host. Use the dashboard only in a trusted single-host installation.
Keep the IPv4 loopback listener private. It exposes digests and sizes without
authentication and is intended for manual diagnosis. The views are read-only
and contain metadata only. [Production requirements](PRODUCTION.md)

## Start a disposable mirror group

For the supervised launcher, follow [Start and verify](LOCAL_CLUSTER.md#start-and-verify).
The same `FORGE_CLUSTER_DASHBOARD=1 FORGE_INVENTORY_PORT=0` settings enable
the router's dashboard under `local-cluster`. The launcher enables pinned
inventory on its three managed owners. Leave `FORGE_PREFILL_SOURCE` unset
in the launcher environment.

To manage the owner processes and router separately, use the following steps.

1. From the repository root on Linux, build the service and prepare private
   directories. Use fresh shells without inherited `FORGE_*` settings and
   choose unused loopback ports for the three owners and the router.

   ```sh
   CARGO_BUILD_JOBS=1 cargo build --offline --locked \
     --manifest-path native/service/Cargo.toml --target-dir native/service/target --bin forge-service
   service="$PWD/native/service/target/debug/forge-service"
   umask 077
   demo=$(mktemp -d /tmp/forge-dashboard.XXXXXXXX) || exit 1
   mkdir "$demo/owner-a" "$demo/owner-b" "$demo/owner-c" "$demo/actions" || exit 1
   printf 'service=%s\ndemo=%s\n' "$service" "$demo"
   ```

2. Set `service` and `demo` to those same absolute paths in each terminal.
   Run one command per terminal and wait for all three owners to print their
   gRPC addresses. `FORGE_PREFILL_SOURCE=1` enables pinned inventory and
   capacity probes on each standard owner. The owners need only their gRPC ports.

   ```sh
   FORGE_PREFILL_SOURCE=1 "$service" "$demo/owner-a" 19101
   FORGE_PREFILL_SOURCE=1 "$service" "$demo/owner-b" 19102
   FORGE_PREFILL_SOURCE=1 "$service" "$demo/owner-c" 19103
   ```

3. In a fourth terminal, set the same paths and start the local action
   authority. The example uses the default three mirror acknowledgements and
   enables a 64 MiB resident RAM budget. The default `first-hit` admission
   can retain an eligible complete, verified read. Use normal REAPI traffic
   through the printed gRPC address to populate the views.

   ```sh
   FORGE_CLUSTER_DASHBOARD=1 FORGE_INVENTORY_PORT=0 \
     FORGE_FRONTEND_RAM_BYTES=67108864 \
     "$service" cluster "$demo/actions" 19092 19101,19102,19103
   ```

4. Open `http://127.0.0.1:PORT/` using the address printed after `inventory=`.
   Port `0` asks the OS to assign a port, which may change after restart.
   For JSON, set `PORT` to the printed inventory port and run
   `curl -fsS --max-time 6 "http://127.0.0.1:$PORT/api/cluster?group=0"`.
   Use the literal loopback address printed by the router to satisfy the
   listener's Host check. `/metrics` on the same port serves router counters.

Stop the router before stopping the owners. To reopen an enrolled cluster, use
`cluster-current "$demo/actions" 19092` with the same router environment and
original owners on the same ports. Reopen owner directories with
`FORGE_REQUIRE_EXISTING_STORE=1` and keep `FORGE_PREFILL_SOURCE=1`. RAM entries
clear when the router restarts. [Native configuration](NATIVE_CONFIG.md)

## Read a page

| View | HTML GET | JSON GET | Contents |
| --- | --- | --- | --- |
| CAS | `/` | `/api/cluster` | Indexed digests and sizes from one mirror group, copy observations in owner order and the assigned group in the displayed placement generation. Use `?group=N` for a zero-based group. The default is `0`. |
| Digest lookup | `/lookup?hash=H` | `/api/lookup?hash=H` | One CAS digest in its assigned group on the current active placement. |
| Hot CAS | `/hot` | `/api/hot` | Digest-and-size keys currently resident in this router's RAM. An empty page is normal with caching disabled or before a verified fill. |
| Actions | `/actions` | `/api/actions` | Indexed action digests and declared input sizes, ordered by digest then size. An indexed action can still miss in ActionCache if an output is unavailable. |
| Capacity | `/capacity` | `/api/capacity` | A fresh report for all active groups. Each group lists its owners by zero-based slot and shows its remaining logical quota headroom when all three samples qualify. |

The HTTP response body limit is 64 KiB. CAS, Hot CAS and Actions return at
most 32 rows per page. Continue a
JSON walk by passing its `next` value as the exclusive `after` cursor on the
same view and CAS group. CAS cursors are lowercase 64-character hex digests.
Hot and action cursors append `-` and the decimal size. `next: null` ends the
visible walk. Each request samples live state. Start over after a generation
change, owner recovery or concurrent changes that could add rows behind the
cursor.

CAS JSON `available` reports which owners answered this page. In each row's
`copies` array, `true` means indexed, `false` means absent in the answering
owner's covered range and `null` means unknown. If `complete` is false, keys
indexed only by an unavailable owner may be missing from the listing. Even
when `complete` is true, the page describes one group at the time of observation.
A listed copy requires separate payload verification. A hot row describes
RAM residency independently of current owner availability.

## Read capacity

Choose **Capacity** from the dashboard, or query the router's inventory port.

```sh
curl -fsS --max-time 6 "http://127.0.0.1:$PORT/api/capacity"
```

Capacity takes no query parameters and has no cursor. The router selects one
active placement generation and checks each owner against its expected
identity. Owners sample independently. The report is fresh per request and
can span different owner revisions. `complete` is true only when every
expected owner returned a valid pinned sample. An older or disabled owner,
a timeout, a busy owner or a pin mismatch leaves that owner's `capacity`
as `null` with its status. A partial report stays HTTP `200` and retains
the observations from answering owners.

The HTML shows bytes, objects and parts used against their configured limits.
JSON includes exact decimal-string quantities for each limit, use and
remainder. The byte charge includes the committed segment end, reserved tail
and encoded action result bytes. JSON also reports the write fence, optional
indexed chunk bytes and per-path file lengths, allocated bytes and filesystem
availability. `null` means unknown. Indexed chunk bytes require occupancy
accounting on that owner. File readings are independent of the logical quota
revision. Two paths may report the same filesystem's available space.

Each group's quota headroom is the smallest remainder per quota across its
three writable owners. It is `null` when any sample is missing or any owner
reports a write fence. A complete report can still have a fenced owner or
unknown optional file observations. Headroom describes configured quotas.
Disk space, reclaimability and future admissions require separate evidence.
[Capacity measurements](CAPACITY.md)

## Look up one CAS digest

Send exactly one `hash` parameter with 64 lowercase hexadecimal characters.
All-zero and all-`f` values are valid inputs. The router chooses the group.
Supply only the hash, without a size, group or pagination cursor.

For a populated example, use the `guest-load` binary built by the
[launcher instructions](LOCAL_CLUSTER.md#start-and-verify) to seed fixture 42
through the example router on gRPC port 19092. Set `PORT` to the port printed
after `inventory=`. Open the printed lookup URL in a browser.

```sh
load="$PWD/native/service/target/debug/examples/guest-load"
hash=426a3050f1b617195d0a949b9959657475350659ee68740521506d3db8ce973a
"$load" seed 19092 42 1 &&
  printf '%s\n' "http://127.0.0.1:${PORT:?set the printed inventory port}/lookup?hash=$hash" &&
  curl -fsS --max-time 6 "http://127.0.0.1:$PORT/api/lookup?hash=$hash"
```

This JSON shows the expected result for that seed on a fresh, healthy
one-group cluster.

```json
{"generation":1,"group":0,"groups":1,"hash":"426a3050f1b617195d0a949b9959657475350659ee68740521506d3db8ce973a","size":131072,"copies":[true,true,true],"available":[true,true,true],"complete":true}
```

| Field | Meaning |
| --- | --- |
| `generation` | Active placement generation used for the observation. |
| `group`, `groups` | Zero-based assigned group and total active group count. |
| `hash` | The queried digest. |
| `size` | Indexed size in bytes, or `null` when no answering owner reports the digest. |
| `copies` | Three values in committed owner order. `true` means indexed, `false` means no matching row on an answering owner, and `null` means unknown. |
| `available` | Three booleans in the same order, indicating which member inventories answered. |
| `complete` | All three members answered. An incomplete lookup can still show positive copy observations. |

The empty blob is implicit in CAS and has no inventory row. Its digest
can show three negative observations even while the empty read succeeds.

The lookup requests one pinned inventory page per member of that group.
Each of the three responses contains at most 128 metadata rows. Only
the requested key appears in the result.
The owner cursor is strictly exclusive, so the router starts just before the
digest in key order and uses the initial page for the lowest key. The lookup
has no continuation. It reads index metadata only, leaves inventory and
growth state unchanged, and gives no guarantee of a CAS read or ActionCache
hit. It ignores historical copies and groups that are still being staged.
During growth, compare the reported generation with committed membership
and repeat the lookup after activation if placement changed.

## Diagnose an incomplete view

- With `FORGE_CLUSTER_DASHBOARD` unset or `0`, an enabled inventory listener
  serves `/metrics` and returns `404` for dashboard routes. Without
  `FORGE_INVENTORY_PORT` the listener is off. Dashboard enablement requires
  a valid inventory port and `local-cluster`, `cluster` or `cluster-current`.
  Edges, quorum routers and standalone services have no cluster dashboard.
- Use a compatible service build across the router and owners. An older
  owner without the pinned inventory RPC, an identity mismatch or a malformed
  reply can fail the page while ordinary service RPCs still work. Check the
  owner flags, versions and logs. An unsupported RPC provides no copy evidence.
- A temporarily unavailable view can return `503`, for example when no owner
  inventory answers or when an action index sample is busy. HTML GETs show
  an unavailable page with a retry link and navigation to the other views.
  On a CAS page, select another shard to inspect that group independently.
  During a busy observation, wait and retry when the observation slot is
  free. The diagnostic displays no copy evidence. JSON endpoints still
  return `503` with an empty body in these cases. For persistent CAS failures use
  `"$service" cluster-health "$demo/actions"` to check endpoint response and
  identity. Check inventory support and stored bytes separately.
  [Health diagnostics](HEALTH.md)

For digest lookup, an unanswered owner gives an unknown copy. If every
owner is unanswered or the observation is invalid, the lookup returns
`503`. For a persistent unknown, run `cluster-health` against the router's
action directory (`"$root/actions"` under `local-cluster`). Check the
committed owner order, restore the original owner identity on its assigned
port, then retry using the current dashboard address. Follow the
[launcher recovery guide](LOCAL_CLUSTER.md#recover-from-a-managed-owner-exit)
for managed owners. If an answering owner reports a missing copy or
corruption is suspected, use the bounded [scrub](SCRUB.md) walk for the
reported generation and group to verify stored bytes. Keep its cursor
separate from dashboard `after` cursors. Choose a recovery procedure only
after verifying the findings.

The inventory listener shares four HTTP connections with metrics and limits
connection lifetime to five seconds. CAS inventory and capacity share one
router observation slot. Each CAS observation uses up to three diagnostic
RPCs with at most 128 metadata rows per owner. Capacity uses up to 24
diagnostic RPCs, one per owner, and reads counters without scanning keys.
Both use a common two-second deadline per observation and share transport
and owner admission limits with foreground requests. A conflicting reply
or invalid stream completion cannot count as owner evidence. Other views
do not trigger capacity probes.

An action scan has its own slot. It tries to acquire the store read lock
without waiting. Once acquired, the worker holds the lock and its slot
until the disk read finishes, even if the HTTP client disconnects or times
out. Page one group at a time and back off under load. RAM capacity is per
router across all groups and generations. Budget separately for allocator,
index, response and in-flight memory. [Router RAM limits](ROUTER_RAM.md)

## Verify on Linux

From the repository root, with the locked dependencies cached, run the local
process suites for opt-in, copy visibility, pagination, capacity and action metadata.
The cluster dashboard suite also checks navigation to a healthy shard
after all owners of the default shard stop. The capacity fixture checks
distinct quota samples on two groups and requires a partial report when
one owner of the first group stops while the second group stays healthy.

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml \
  --test cluster_dashboard --test cluster_dashboard_policy \
  --test cluster_dashboard_pages --test cluster_dashboard_actions
```
