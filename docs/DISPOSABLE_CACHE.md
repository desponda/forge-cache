# Disposable sharded cache

This opt-in profile routes each digest to one standard owner. Use it for
trusted, throwaway builds on a local host. It provides no replica-loss
tolerance, repair queue or backup. Losing an owner store loses the cached
objects assigned to it. Existing three-copy and two-copy catalogs keep
their current enrollment and acknowledgement rules.

The profile uses ordinary owner stores and a local authority directory.
Strictly restarting the same stores preserves their contents when the
underlying filesystem preserves them. A temporary filesystem can disappear
on reboot. A local disk is still only one copy and is not a recovery source.
Losing the authority directory also loses its placement and action records.
Keep the authority and owner directories private and separate from any
existing cache. Do not point initialization at a standard or quorum catalog.

## Start a fresh instance

Use a fresh parent directory. Prepare one, two, four or eight distinct
standard owner stores. Keep owner and authority state out of shared or
production data paths.

```sh
umask 077
FORGE=/absolute/path/to/forge-service
ROOT="$HOME/.local/state/forge-disposable-01"
mkdir -m 700 "$ROOT"
mkdir -m 700 "$ROOT/authority" "$ROOT/owner-1" "$ROOT/owner-2"
"$FORGE" prepare-member "$ROOT/owner-1"
"$FORGE" prepare-member "$ROOT/owner-2"
```

Start each owner in a separate terminal and leave it running. Use strict
reopen even on the first start after preparation:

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

Inspect capacity before routing builds. Start the router in a separate
terminal and keep it running:

```sh
"$FORGE" disposable-capacity "$ROOT/authority"
"$FORGE" disposable-router "$ROOT/authority" 19000
```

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
digest is unavailable, the profile cannot serve that digest. A write must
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
