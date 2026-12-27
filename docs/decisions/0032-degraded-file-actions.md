# 0032. Reuse a new build result during one storage disconnect

A shared large cache could acknowledge a file with one owner offline, yet
refuse the action referring to it. The next build would have to repeat the
work. The default remains three verified copies. Local serving processes
can opt into [file-only updates](../LARGE_TEAM.md#opt-in-to-action-publication-with-one-owner-unavailable)
without changing the storage format or the eventual replica count.

## Decision

Apply the exception only on the active two-acknowledgement large catalog
outside rebuilds. Require existing receipts and attempt all three pinned
owners per file, even during cooldown. Omit at most one identity across
the entire closure. Only an observed socket refusal or reset while opening
a fresh read qualifies. Once response headers arrive, fail the update on
any read error. Each survivor must return the complete file, correct digest
and length and successful terminal status. The proof keeps one transfer
permit per file and retains no payload. The existing total deadline still
covers admission, reads and debt confirmation.

After all proofs succeed, renew each affected repair ticket. Compare
the exact CONFIG value and revision, the ordered placement identities,
usage and the existing receipt and ticket revisions. The repair operation
cannot issue missing receipts. Recheck those conditions after a definite
conflict. A lost renewal reply ends the request. A repair worker holding an
older revision cannot retire a refreshed ticket.

The action transaction uses the same placement fence. This order also
applies when the stored action is byte-identical. A later failure can
leave extra repair work. A lost action commit response is ambiguous.
Resolve it by reading the action again. Do not replay the transaction
automatically.

## Alternatives and limits

Generic mirror fallback can skip a cooling owner or tolerate a missing
object. Either would allow publication with weaker evidence. A stale CAS
acknowledgement, a RAM hit or a compact action-lookup proof also cannot
replace the two fresh stream checks. Requiring three copies everywhere
remains useful when full redundancy at publication matters more than
reusing a new build during a disconnect.

A [one-host trial](../VERIFICATION.md#publish-a-build-result-during-an-owner-outage)
verified a new hit during an outage and after repair. Two failures can
still make a result unavailable. Files in directory closures, pending
placements, upgrades and independent hardware need separate evidence.
