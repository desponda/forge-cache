# 0037. Replace a lost disposable member without clearing other shards

## Decision

Keep the same slot count and ports. Replace exactly one pinned identity
with the router stopped. The [one-copy profile](0035-disposable-shards.md)
continues to use one authority and no repair workers. Rebuilding an
authority for a single failed disk would discard unrelated action hits.
Adopting whatever answers at a port could silently accept the wrong
volume. A stopped handoff lets operators verify a fresh mount and its
prepared identity. No CAS payload is copied or restored.

## Authority and recovery

The initial manifest remains byte-compatible with v1. After the first
replacement a v2 manifest names the current generation, the ordered port
and pin rows, and one retired slot and pin per transition in chronological
order. Its final line seals the body. The action receipt binds the
generation and the SHA-256 of the entire canonical file. The history
reconstructs the exact predecessor, prevents pin reuse, and bounds an
idempotent retry to the last transition. Limit the file to 32 KiB and
history to 256 changes. Plan a fresh authority and a cold action index
before reaching that limit.

Hold the authority directory lock and exclusive database. Use the opened
directory for the store, roster and publication so a change to the
operator's path cannot redirect one file to another store. Validate all
prospective owner replies with a shared probe deadline. Reject an
unavailable or write-fenced survivor. For the new pin require empty
usage counters, no committed or reserved tail, and a measured empty
payload file. The operator must fence the old volume, verify the mount,
and isolate the candidate through cutover. The observations grant no
lease and cannot identify a physical device.

| Interruption | Behavior on strict reopen |
| --- | --- |
| Before durable prepare | Only the current roster matches the receipt. |
| After prepare with the old name visible | Retire the pending change before serving again. Ignore staging bytes. |
| After rename with the exact successor visible | Require the prepared transition and predecessor. Sync the file and parent before finalizing. |
| After finalization but before command output | An exact retry reports the committed receipt without testing for an empty candidate again. |
| Restore one older file after commit | Refuse the mismatch. Restore a consistent backup under an external generation fence. |

An older binary can read the old roster before the switch. Keep all
router versions and competing operators stopped during replacement and
recovery. A coordinated rollback of both files cannot be detected from
those files alone. Do not reuse the authority after such a rollback
without a separate trusted record.

## Verification

Run the [one-copy checks](../VERIFICATION.md#one-copy-outage). They
exercise pinned replacements, retained actions, cold reopen, interrupted
publication and refusal of stale rosters. A stopped change leaves a
window of unavailability. Independent-host survival, live replacement
and protecting a download after a cache hit remain open.
