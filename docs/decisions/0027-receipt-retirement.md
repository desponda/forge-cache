# 0027. Withdraw unreferenced receipts before reusing owner space

## Problem

The [shared catalog](0018-shared-catalog.md) can exhaust 65,536
receipt slots even if every disk has free space. Removing an action
does not identify all the objects safe to drop. Other actions can share
a blob through a nested directory. A slow upload can receive three owner
acknowledgements, wait for maintenance, then publish an invalid receipt
if maintenance has removed one of the acknowledged copies.

## Decision

Add an explicit, one-way v3 lifecycle to the two-ack catalog. Wrap the
canonical placement bytes with a monotonically increasing receipt serial
and, while marked, up to 16 sorted digest, size and creation-revision
triples. Keep the original voter and owner bootstrap. An ordinary
withdrawal changes visibility without moving an object to a different
group. Growth and owner replacement preserve the serial. A mark and a
placement transition cannot be active at the same time.

1. Upgrade all roles and drain old writers before activation. Operators
   serialize maintenance. A selection reads one catalog cut and
   excludes every dependency and ticket it sees. It is advisory.
2. Compare the exact configuration and receipt incarnations and the
   absence of repair tickets to mark a cohort. Keep each receipt
   readable. Fence new admissions of these digests. Writers that
   collected acknowledgements under an old serial cannot carry that
   proof across a serial change, even when membership stayed identical.
3. Scan action closures at one fixed revision after marking. Check all
   stored dependencies, row count and charged bytes. Any reference,
   malformed record, lost historical revision or scan timeout leaves
   the mark in place. An explicit cancellation clears it. Once the
   scan proves absence, newly published references remain fenced until
   the transaction deletes all selected receipts, debits usage and
   clears the mark together. Recheck ticket absence in that transaction.
   A definite compare failure allows bounded retry. An ambiguous
   mutation requires inspection.
4. If physical space is needed, stop just one owner. Lock its existing
   volume, match its pin, check the survivors, prove each receipt and
   repair ticket absent, and audit the store. Advance the serial and
   repeat the absence check under the new fence. A later upload cannot
   use the stopped owner's acknowledgement. A new two-owner admission
   must leave repair work. Remove local manifests and then trim any
   verified free suffix. A partial failure needs inspection and retry
   after strict reopen. No step deletes a shared live chunk.

This preserves dependencies of actions still in the catalog. A client
holding a result whose action has already been retired has no read
lease. Keep those builds out of the retirement window. A lifecycle
transition can also abort unrelated in-flight admissions. A successful
read started before withdrawal can finish after the receipt disappears.

## Alternatives and limits

Deleting owner bytes first can strand a visible receipt. A single
unfenced scan can race new action publications. A reverse index could
reduce scan cost but would require a recoverable reference update for
every replacement, deletion and nested dependency, including upgrades
from records with no such index. Keep the first implementation explicit
and measurable.

The [capacity drills](../VERIFICATION.md#retirement-at-both-catalog-limits)
released slots at both count limits. Scanning 16,384 small actions
took about five seconds in the first local guest and 644 ms with
eight-row action pages. These are historical observations of the
eight-row policy at those revisions, not measurements of the adaptive
policy below. Selection can separately scan all receipts, tickets and
actions. A bounded result count does not bound the scan to that many
rows. This is manual recovery for the [team trial](../QUORUM_TURNOVER.md).
Routine eviction, independent
host recovery and sustained high-rate write admission remain open.

## Follow-up on receipt pressure

Use separate private page limits for fixed-width receipts and variable
action records. The selector can request 512 receipt rows under a 96 KiB
response ceiling. A small set of disjoint digest ranges bounds the
remaining count work per range without relying on balanced prefixes or
a trustworthy count to skip empty ranges. These limits preserve the
ordinary inventory cursor and do not change the catalog format.
The [paired trial](../VERIFICATION.md#receipt-pressure-and-owner-reuse)
reduced selector wall time at the receipt limit. The new plan derives
per-group totals from the authenticated records already needed for
selection. A separate mutable reference index would change every action
update and introduce a second recovery obligation. Revisit that tradeoff
if large action walks dominate sustained pressure.

For turnover scans, use the sealed charged action-byte total at the
pinned catalog cut to select bounded internal pages. When the total is
at most 4 MiB, request up to 64 action rows per page and visit one
contiguous range through 4,096 actions, or 16 ranges from 4,097 through
the 16,384-action limit. A 64-row page bounds each reply and decoded page
more tightly than the 512-row experiment. That experiment needed just
32 page requests for the balanced full catalog. If the charged total
is inconsistent, the voter could assemble 512 maximum-size rows before
the router rejects an oversized response. Reducing the bound to 64
limits that work while retaining an eightfold reduction in page requests
on the [balanced fixture](../VERIFICATION.md#bounded-action-scan).
One compact range takes at most 64 pages. Across 16
ranges, skew can raise the worst case to 271 page requests at 16,384
actions. Above 4 MiB, retain the eight-row page and the previous
count-based range estimator. In both cases visit every range and
reconcile all action rows and charged bytes with sealed usage. This
only changes scan request sizing. The operator needs no new index.
Catalog format, public inventory paging, the 512-row candidate-receipt
cap and the 8 MiB plus 32 KiB wire bound remain unchanged.
