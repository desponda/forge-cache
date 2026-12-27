# Disposable sharded cache

This opt-in profile routes each digest to one standard owner. Use it for
trusted, throwaway builds on a local host. It provides no replica-loss
tolerance, repair queue or backup. Losing an owner store loses the cached
objects assigned to it. The replicated profiles
still target three copies, including when they accept two acknowledgements.
See the [capacity comparison](CHOOSE_A_CACHE.md#how-many-copies-will-i-pay-for).

The profile uses ordinary owner stores and a local authority directory.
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

Configure Bazel with `--remote_cache=grpc://127.0.0.1:19000`. Use the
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

## Avoid fetching outputs twice on a hit

By default, the router streams each dependency before returning an action.
Downloading the result later can send those bytes through the router a
second time. To check file contents at the storage process, start **every**
pinned standard owner with `FORGE_LOCAL_VERIFY=1`. Then set the same flag
on `disposable-router`. For the two-owner example, run the following in
separate terminals after preparing the stores and initializing the authority.

```sh
FORGE_REQUIRE_EXISTING_STORE=1 FORGE_LOCAL_VERIFY=1 "$FORGE" "$ROOT/owner-1" 19101
FORGE_REQUIRE_EXISTING_STORE=1 FORGE_LOCAL_VERIFY=1 "$FORGE" "$ROOT/owner-2" 19102
FORGE_LOCAL_VERIFY=1 "$FORGE" disposable-router "$ROOT/authority" 19000
```

Each action lookup obtains a fresh digest and size receipt from the
selected owner for every distinct file dependency. This includes the
leaves of output trees. The router still fetches and parses every Tree
descriptor and streams bytes when publishing an action. Downloads keep
their original integrity checks. No result is retained for the next lookup.
The same loss window between a hit and its download remains.

A router can start while a peer is offline. If a reachable owner lacks the
verifier, a lookup that needs it returns an error. There is no silent retry
as a full read. A pin mismatch, invalid proof or interrupted response also
fails the lookup. The [outage rules](#misses-writes-and-downloads) still
apply before the owner responds. To roll back, first restart the router
with the flag unset or `0`. Then disable the verifier on the owners.

See [measuring lookup traffic](VERIFICATION.md#one-copy-action-lookup-traffic)
for a controlled test and the limits of these measurements.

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
