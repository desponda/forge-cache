# 0035. Give rebuildable data one fixed owner

## Decision

Offer an independent [disposable deployment](../DISPOSABLE_CACHE.md) for
users who prefer paying to rebuild lost work over keeping spare copies.
Every SHA-256 blob has exactly one assigned standard owner. The initial
placement selects the slot by the first two digest bytes interpreted as
a little-endian integer modulo the owner count. Choose 1, 2, 4 or 8 owners
once. The router pins each store identity and records a fingerprint of
the canonical roster in its local action database.

## Why a separate deployment

Reducing the acknowledgement count in a replicated catalog leaves the
other copies due for repair. Silently forgetting those obligations would
break its recovery contract. A single unsharded server is simpler when
losing the whole cache is acceptable. Here the router can still reach
unaffected owners. An action that uses any unavailable output must miss
at lookup. Only an explicit absence or a typed opening disconnect can
establish that miss. A failed upload stays a failed upload.

A fresh empty disk at an old address has the wrong identity. Never
enroll it automatically. Rerouting only new writes on a membership
change would strand old data and make action proofs ambiguous. For
permanent loss, use a new cache and warm it with builds.

## Evidence and limits

In the [one-copy trial](../VERIFICATION.md#one-copy-outage) two warm
actions spanned four owners. With one process stopped, one action executed
locally and one hit remotely. With uploads enabled the build also warned
about failed writes to the missing slot. Both actions hit after strict
reopen. The trial ran on a single Linux guest. It measured neither device
savings nor survival across machine failures.

Each lookup verifies the dependencies, which costs reads. There is no
lease between the action hit and the download. Eviction or disk failure
in that window can interrupt the build. Retain the replicated service
when cache continuity justifies its storage cost.
