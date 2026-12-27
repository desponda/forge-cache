# Disposable sharded cache

This opt-in profile routes each digest to one standard owner. Use it for
trusted, throwaway builds on a local host. It provides no replica-loss
tolerance, repair queue or backup. Losing an owner store loses the cached
objects assigned to it. The replicated profiles
still target three copies, including when they accept two acknowledgements.
See the [capacity comparison](CHOOSE_A_CACHE.md#how-many-copies-will-i-pay-for).

For a single router, use ordinary owner stores and a local authority
directory. For multiple routers, see [independent action shards](#independent-action-shards).
Strictly restarting the same stores preserves their contents when the
underlying filesystem preserves them. A temporary filesystem can disappear
on reboot. A local disk is still only one copy and is not a recovery source.
Losing the authority directory also loses its placement and action records.
Keep the authority and owner directories private and separate from any
existing cache. Do not point initialization at a standard or quorum catalog.

## Start a fresh instance

On a trusted Linux host, choose an unused directory below your home
and prepare one, two, four or eight distinct
standard owner stores. Keep owner and authority state out of shared or
production data paths.

```sh
umask 077
FORGE=/absolute/path/to/forge-service
ROOT="$HOME/forge-disposable-01"
mkdir -m 700 "$ROOT"
mkdir -m 700 "$ROOT/authority" "$ROOT/owner-1" "$ROOT/owner-2"
"$FORGE" prepare-member "$ROOT/owner-1"
"$FORGE" prepare-member "$ROOT/owner-2"
```

Run each owner in its own terminal with the same `FORGE` and `ROOT` shell
variables. Leave both running. Use strict reopen even on the first start
after preparation.

```sh
FORGE_REQUIRE_EXISTING_STORE=1 "$FORGE" "$ROOT/owner-1" 19101
FORGE_REQUIRE_EXISTING_STORE=1 "$FORGE" "$ROOT/owner-2" 19102
```

After the selected owners are healthy, initialize the fresh authority with
their ports in order. Add one port per prepared owner. For this two-owner
example, each digest maps to exactly one of those owners.

```sh
"$FORGE" disposable-init "$ROOT/authority" 19101 19102
```

Keep the router stopped for the capacity check. This opens the existing
action database exclusively and matches its receipt to the checksummed
roster. A report with `"complete": false` leaves aggregate totals null
when even one owner cannot be checked. Inspect per-owner status, including
write fences, before starting the router. Each owner has its own quota.
A free byte on one owner cannot serve a write assigned to another.

```sh
"$FORGE" disposable-capacity "$ROOT/authority"
"$FORGE" disposable-router "$ROOT/authority" 19000
```

For a cache-only Bazel trial set `--remote_cache=grpc://127.0.0.1:19000`,
`--remote_instance_name=`, `--remote_executor=` and
`--noremote_cache_compression`. Use the
[read and write outage trial](../test/disposable-cache/README.md) to
rehearse the tradeoff on a fresh cache. Blobs are limited to 16 MiB.
Roster changes, online expansion, replacement, retaining volumes and
router RAM caching are unavailable here.

Keep the router and owner ports private to the trusted local build
environment. This profile has a local authority and no failover router.
Do not run `disposable-init` over an existing authority directory. Preserve
an uncertain or failed directory for diagnosis and use a fresh root for a
new trial.

## Misses, writes and downloads

A verified `NOT_FOUND` for an object, or a typed connection refusal/reset
before any response evidence, is a cache miss on reads. If an ActionResult
references an object that is already absent, the router must withhold that
hit so the build can execute again. A miss is not permission to ignore
timeouts, other transport errors, corruption, a wrong owner pin, unsupported
data, admission refusal or a malformed response. Those failures remain
errors.

There is no copy to fall back to and no repair path. If the only owner for a
digest is unavailable, the profile cannot serve that digest. Bazel can still
finish a cache-only build with a failed-upload warning. A write must
receive the selected owner's exact successful acknowledgement before it
can be acknowledged. An unavailable owner is not a successful write and
must not produce a published ActionResult.

Bazel may download outputs after accepting an ActionResult. The lookup
checks the referenced bytes at that time, but there is no lease across the
later ByteStream request. If the sole copy disappears after the hit, the
download can fail. Re-run the build against a working cache or allow local
execution. Do not use this profile where that loss window is unacceptable.

## Restart and cost

Stop the router and each owner cleanly. Restart owners against the same
directories with `FORGE_REQUIRE_EXISTING_STORE=1`, then restart the router
with the same authority directory and port:

```sh
FORGE_REQUIRE_EXISTING_STORE=1 "$FORGE" "$ROOT/owner-1" 19101
FORGE_REQUIRE_EXISTING_STORE=1 "$FORGE" "$ROOT/owner-2" 19102
"$FORGE" disposable-router "$ROOT/authority" 19000
```

Do not initialize again on restart. A missing or replaced store is not an
empty store to adopt. Preserve it and investigate before starting a new
instance.

One payload copy avoids the extra owner payload writes of replicated
profiles. It does not remove digest checks, index and authority writes,
filesystem metadata or required durability work. Device totals can also
include other traffic. No measured write-amplification or performance
claim is established by this guide.

## Independent action shards

Use this separate layout to share action results between stateless edges
without tripling payload storage. It is an opt-in, trusted loopback trial.
Choose 1, 2, 4 or 8 standard CAS owners and 2, 4 or 8 action stores.
Prepare a new, private directory per store. All pins and ports must be
distinct. Bind the action stores once, before they hold any records.

```sh
set -eu
umask 077
FORGE=/absolute/path/to/forge-service
ROOT="$HOME/forge-action-shards-01"
MAP="$ROOT/layout"
mkdir "$ROOT"
for store in cas0 cas1 ac0 ac1
do
    mkdir "$ROOT/$store"
    "$FORGE" prepare-member "$ROOT/$store" > "$ROOT/$store.pin"
done
CAS_MEMBERS="19101=$(cat "$ROOT/cas0.pin"),19102=$(cat "$ROOT/cas1.pin")"
ACTION_MEMBERS="19201=$(cat "$ROOT/ac0.pin"),19202=$(cat "$ROOT/ac1.pin")"
"$FORGE" disposable-layout "$MAP" "$CAS_MEMBERS" "$ACTION_MEMBERS"
"$FORGE" disposable-bind "$MAP" 19201 "$ROOT/ac0"
"$FORGE" disposable-bind "$MAP" 19202 "$ROOT/ac1"
```

Run each command in its own shell with the same `FORGE`, `MAP` and `ROOT`
values. Both edges serve Bazel. Keep all four storage listeners private.
Their startup lines indicate bound ports, not end-to-end readiness.

```sh
FORGE_REQUIRE_EXISTING_STORE=1 "$FORGE" "$ROOT/cas0" 19101
FORGE_REQUIRE_EXISTING_STORE=1 "$FORGE" "$ROOT/cas1" 19102
"$FORGE" disposable-actions "$MAP" 19201 "$ROOT/ac0"
"$FORGE" disposable-actions "$MAP" 19202 "$ROOT/ac1"
"$FORGE" disposable-edge "$MAP" 19000
"$FORGE" disposable-edge "$MAP" 19001
```

For restart, repeat only the listener commands. Keep the exact layout
and stores paired. The file is created exclusively. Changing a port, pin
or list order changes the binding. A fresh layout requires fresh stores.
Stop a failed deployment before replacing it. Never silently remove a
member from the list. The single-router `disposable-capacity` command
does not cover this layout.

Every action goes to one record shard. The edge checks all dependencies
against their assigned owners even if another edge verified them earlier.
A refused connection at lookup can become an affected miss. A partial
reply, wrong pin or invalid record remains an error. While an action
store is unavailable, other record shards can still serve results whose
dependencies survive. Published objects have no second copy. Lost
acknowledgements, a full shard or loss during download can fail a client
request. Keep a working local build path.

Run the [two-edge trial](VERIFICATION.md#one-copy-action-shards) before
evaluating this design. [Decision 0040](decisions/0040-disposable-action-shards.md)
explains the routing and failure boundaries.
