# Run a local cluster in the foreground

On a trusted Linux host, run one loopback router and three non-evicting
owners as an unprivileged foreground job with a private storage directory.
The examples use standard owners. See the [launcher settings](NATIVE_CONFIG.md#supervised-local-cluster)
and the [dedicated large-owner option](#use-dedicated-large-owners).

For a ready-to-run two-ack profile with a 32 MiB router cache, use
[`./try-forge --new-cache DIR`](FIRST_BUILD.md#use-a-persistent-cache).
The direct commands below show the default three-ack policy.

## Start and verify

From the repository root with the locked Rust dependencies cached, build
the service and the synthetic CAS client. Use free ports for the router
and owners and start from a shell without unrelated `FORGE_*` settings.

```sh
CARGO_BUILD_JOBS=1 cargo build --locked --offline \
  --manifest-path native/service/Cargo.toml \
  --target-dir "$PWD/native/service/target" --bin forge-service --example guest-load || exit 1
service="$PWD/native/service/target/debug/forge-service"
umask 077
root=$(mktemp -d /tmp/forge-local.XXXXXXXX) || exit 1
printf 'root=%s\n' "$root"
FORGE_CLUSTER_DASHBOARD=1 FORGE_INVENTORY_PORT=0 \
  "$service" local-cluster "$root" 19092 19101 19102 19103
```

Wait for `127.0.0.1:19092 inventory=127.0.0.1:<port>`. Open the URL
`http://127.0.0.1:<port>/` using the actual inventory port. The launcher enables
pinned inventory on all three supervised owners for live growth, even
with HTTP disabled.
Leave `FORGE_PREFILL_SOURCE` unset in the launcher environment.

In another terminal at the repository root, set `root` to the printed
directory. Write eight synthetic blobs through the router and read
them back with exact byte checks.

```sh
service="$PWD/native/service/target/debug/forge-service"
load="$PWD/native/service/target/debug/examples/guest-load"
"$load" seed 19092 0 8 && "$load" verify 19092 0 8
```

Expect exit zero and a verify receipt with `count=8` and
`totalBytes=1048576`. This checks the client read path. The
[dashboard guide](CLUSTER_DASHBOARD.md) explains how to inspect owner
presence and placement. Use [scrub](SCRUB.md) for replica byte checks.

## Restart the same cluster

Press Ctrl+C in the launcher terminal and wait for it to exit. SIGTERM
also requests shutdown. The launcher handles either signal before
readiness or during recovery, drains the router, then stops and reaps
its managed owners. Preserve
`"$root/actions"` and `"$root/owner-1"` through `"$root/owner-3"`. Reuse the
same router port and the same three owner ports in the original order.

```sh
FORGE_REQUIRE_EXISTING_STORE=1 FORGE_CLUSTER_DASHBOARD=1 FORGE_INVENTORY_PORT=0 \
  "$service" local-cluster "$root" 19092 19101 19102 19103
```

After readiness, rerun only `"$load" verify 19092 0 8` and use the new HTTP
address. After an append, start external owners on their committed ports
before restarting the launcher. For standard owners, cold startup checks
every committed owner's identity and requires all to respond, including
in two-ack mode.
If strict reopen refuses, preserve the stores and follow
[volume recovery](VOLUME_RECOVERY.md).

## Recover from a managed owner exit

The default requires three acknowledgements. An unexpected managed
child exit stops the other managed roles and fails the launcher.
To opt in to single-owner recovery, prefix both launcher invocations
above with `FORGE_MIRROR_ACKS=2`. If one managed owner exits after
readiness, the router can serve with the two surviving owners. A
degraded CAS write requires two acknowledgements and durable repair debt.
The launcher first tries a strict reopen at the original address. It
requires the original owner directory, payload segment, index and
member ID. The index opens through its pinned descriptor under
`/proc/self/fd`, so this recovery path requires Linux procfs.
Restore only the original storage at its original path.

A failed reopen schedules another check in 60 seconds. The launcher
starts at most one replacement per owner in any 60-second window.
The router and survivors stay up while waiting. Check
[repair status](REPAIR_STATUS.md) after the owner rejoins. Startup
failure, router loss, or two managed owners down at once stops the
launcher. A missing or replaced launcher root also stops it, including
while waiting for a retry or for replacement readiness.

## Append a group while serving

Keep the launcher running. Follow the [capacity and health checks](LIVE_GROWTH.md#before-starting).
Set `NEW1`, `NEW2` and `NEW3` to private, empty directories on dedicated
volumes. Start one command per independent terminal with the same
binary and free ports. Wait for all three gRPC addresses.

```sh
FORGE_PREFILL_SOURCE=1 "$service" "$NEW1" 19201
FORGE_PREFILL_SOURCE=1 "$service" "$NEW2" 19202
FORGE_PREFILL_SOURCE=1 "$service" "$NEW3" 19203
```

Run the following checks as the same user. The inventory walk needs
all source owners, even in two-ack mode. Stop if a check fails.

```sh
"$service" inspect-cluster "$root/actions" &&
  "$service" cluster-health "$root/actions"
```

Set `generation` to the inspected value. Append with weight 1.

```sh
"$service" grow-live "$root/actions" "${generation:?set the inspected generation}" 1 19201,19202,19203 &&
  "$service" inspect-cluster "$root/actions" &&
  "$service" cluster-health "$root/actions"
```

Check that the generation advanced by one and the new group lists
`19201,19202,19203` in that order. Only then repeat client verification.

```sh
"$load" verify 19092 0 8
```

Confirm the new group using the [live-growth verification steps](LIVE_GROWTH.md#run-an-append).
Manage the external owners' restarts and storage separately. In the
default strict mode, an external owner outage prevents writes to its
group from receiving the third acknowledgement.

See [Linux launcher verification](VERIFICATION.md#supervised-local-cluster) for the tests.

## Use dedicated large owners

For a new large placement, set `FORGE_CLUSTER_SPOOL_DIR` on the same
`local-cluster` command used above. Use a fresh cache root and an existing
absolute, private scratch directory outside the cache root and its role
volumes. The launcher validates scratch before provisioning the stores.
It sets `FORGE_LARGE_BLOBS=1` and `FORGE_LARGE_INVENTORY=1` on its three
owner children. Leave those variables and `FORGE_PREFILL_SOURCE` unset
in the launcher environment. Follow the [large profile limits](LARGE_CLUSTER.md),
including the shared scratch budget and the all-three ActionCache proof.

For live growth, start external owners using the
[dedicated owner command](LARGE_CLUSTER.md#append-a-triple-while-serving)
and pass `"$root/actions"` to `grow-live` without the spool setting.
Use the [two-ack append procedure](LARGE_REPAIR.md#append-a-triple-while-serving)
if the launcher uses two acknowledgements. Record the committed generation
and ordered port list. Appends add no managed children.

For strict reopen, restore the original root, action store, scratch
path, policy and managed owner ports in their original order. Set
`FORGE_REQUIRE_EXISTING_STORE=1` with the same spool setting. Start the
external owners first on their committed ports using their original
volumes, large flags and strict reopen. Pass only the original triple
to the launcher. The router loads the full committed placement from
disk. The launcher requires all three original stores and member pins.
The router then checks the committed owner identities and capabilities
and allows at most one classified disconnected endpoint across the
placement during strict startup. Restore every external owner before
checking all copies. The launcher handles exits and restarts of its
own children. Manage external owners separately.
