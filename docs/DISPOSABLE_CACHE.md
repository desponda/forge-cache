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
general-purpose router RAM caching are unavailable here.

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

There is no second storage owner or repair path. By default, when
the owner for a digest goes away its downloads miss. Bazel can still
finish a cache-only build with a failed-upload warning. A write must
receive the selected owner's exact successful acknowledgement before it
can be acknowledged. An unavailable owner is not a successful write and
must not produce a published ActionResult.

Bazel may download outputs after accepting an ActionResult. The lookup
checks the referenced bytes at that time. By default it reserves no
bytes for the later ByteStream request. If the sole copy disappears after the hit, the
download can fail. Re-run the build against a working cache or allow local
execution. Do not use this profile where that loss window is unacceptable.

## Keep outputs for immediate download

For builds that download small outputs promptly through the same router,
start the router with the following setting after enrollment.

```sh
FORGE_DISPOSABLE_HANDOFF=1 "$FORGE" disposable-router "$ROOT/authority" 19000
```

Before returning a hit the router verifies every output on its enrolled
owner. It holds the verified bytes in RAM for **five seconds from
publication**. A matching ByteStream or batch read in that window can
finish even if the owner disappears. Ranges share the verified allocation.
An additional download does not extend the window. Another fully
verified action hit can renew it. A fresh action lookup must still
contact storage, and `FindMissingBlobs` still describes owner availability.

Each action must fit **32 distinct digests and 16 MiB** in total,
including Tree records, files and logs. Repeated references count once.
The router has **256 slots and 64 MiB** for these buffers combined,
including reservations during proof and slices still held by responses.
Allow extra memory for RPCs, metadata and allocation overhead. If a
complete action cannot fit, the lookup returns a miss. The router
still checks the owners and reports hard errors. Large actions and
slow consumers can therefore increase local execution.

Keep this option off if owner eviction or access changes must immediately
prevent new downloads. Any client of the same trusted router can read a
retained digest. A restart clears all reservations. A delayed download,
a different router or a lost router can still leave the build without
its output. See the [Bazel check](VERIFICATION.md#download-after-a-hit)
and the [design limits](decisions/0039-action-handoff.md).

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
