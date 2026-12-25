# Local cluster dashboard

Inspect the owner indexes, router RAM cache and local action index from the
cluster host. Use the dashboard only in a trusted single-host installation.
Keep the IPv4 loopback listener private. It exposes digests and sizes without
authentication and is intended for manual diagnosis. The views are read-only
and contain metadata only. [Production requirements](PRODUCTION.md)

## Start a disposable mirror group

1. From the repository root on Linux, build the service and prepare private
   directories. Use fresh shells without inherited `FORGE_*` settings and
   choose unused loopback ports for the three owners and the router.

   ```sh
   CARGO_BUILD_JOBS=1 cargo build --offline --locked \
     --manifest-path native/service/Cargo.toml --bin forge-service
   service="$PWD/native/service/target/debug/forge-service"
   umask 077
   demo=$(mktemp -d /tmp/forge-dashboard.XXXXXXXX) || exit 1
   mkdir "$demo/owner-a" "$demo/owner-b" "$demo/owner-c" "$demo/actions" || exit 1
   printf 'service=%s\ndemo=%s\n' "$service" "$demo"
   ```

2. Set `service` and `demo` to those same absolute paths in each terminal.
   Run one command per terminal and wait for all three owners to print their
   gRPC addresses. `FORGE_PREFILL_SOURCE=1` enables the pinned `ListCas` RPC
   on each standard owner. The owners need only their gRPC ports.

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
| Hot CAS | `/hot` | `/api/hot` | Digest-and-size keys currently resident in this router's RAM. An empty page is normal with caching disabled or before a verified fill. |
| Actions | `/actions` | `/api/actions` | Indexed action digests and declared input sizes, ordered by digest then size. An indexed action can still miss in ActionCache if an output is unavailable. |

Each page returns at most 32 rows and 64 KiB of response body. Continue a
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

## Diagnose an incomplete view

- With `FORGE_CLUSTER_DASHBOARD` unset or `0`, an enabled inventory listener
  serves `/metrics` and returns `404` for dashboard routes. Without
  `FORGE_INVENTORY_PORT` the listener is off. Dashboard enablement requires
  a valid inventory port and `cluster` or `cluster-current`. Edges, quorum
  routers and standalone services have no cluster dashboard.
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

The inventory listener shares four HTTP connections with metrics and limits
connection lifetime to five seconds. The router admits one CAS observation
at a time. It reserves three separate diagnostic RPC slots across all groups
and asks each pinned owner once, with a common two-second deadline and at
most 128 metadata rows per owner. The transport and owner admission limits
are shared with foreground requests. A busy owner can be unavailable on
the page. An extra message, conflicting statuses or a failure after a
returned page invalidates the observation.

An action scan has its own slot. It tries to acquire the store read lock
without waiting. Once acquired, the worker holds the lock and its slot
until the disk read finishes, even if the HTTP client disconnects or times
out. Page one group at a time and back off under load. RAM capacity is per
router across all groups and generations. Budget separately for allocator,
index, response and in-flight memory. [Router RAM limits](ROUTER_RAM.md)

## Verify on Linux

From the repository root, with the locked dependencies cached, run the local
process suites for opt-in, copy visibility, pagination and action metadata.
The cluster dashboard suite also checks navigation to a healthy shard
after all owners of the default shard stop.

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml \
  --test cluster_dashboard --test cluster_dashboard_policy \
  --test cluster_dashboard_pages --test cluster_dashboard_actions
```
