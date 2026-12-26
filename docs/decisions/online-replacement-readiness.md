# Replace one failed mirror on a running local authority

## Decision and scope

Change one durable owner identity while retaining the ordered ports,
partition table, client endpoint and local action database. Increment
the placement generation only on publication. Keep the stopped owner
offline, including after a lost control reply. This decision covers the
standard two-ack authority with externally managed, pinned, non-evicting
owners. All writes must pass through that authority. See the
[operator procedure](../REPLACE_LIVE.md) for profile restrictions.

A stopped rebuild requires fewer transitions and remains appropriate
during scheduled downtime. Treating an empty volume as a restarted owner
could falsely satisfy existing repair or placement observations. Allowing
an edge to keep writing directly through the old layout would bypass the
candidate. The single-authority procedure excludes those cases.

## Gate before starting replacement on a running authority

1. Require the current generation and exact missing port. An immutable
   intent names the old and new membership receipts, slot, original triple,
   proposed identity and monotonically increasing attempt. The action
   store remembers at most 4,096 candidate identities. Reuse of a resolved
   candidate is refused.
2. Take the exclusive placement lease and drain the retired transport. The
   durable membership envelope includes the predecessor and intent. Direct
   readers cannot accept it as an ordinary placement after a process exit.
   Record the attempt and a fence in the action index. Strict reopen can
   reconstruct that record if the envelope reached disk first.
3. The serving route excludes the missing slot. Reads cannot use the new
   process merely because it has the old address. CAS writes require both
   pinned survivors and a durable repair obligation. Suspend ticket
   retirement across the transition.
4. Once copying starts, write the candidate before the survivors for new
   objects on this shard. Hold each mutation through its durable outcome.
   This covers insertions behind the inventory cursor. An action update
   touching the shard must verify its affected output closure on the
   successor triple, including directory descriptors and descendants.
5. Walk the ordered union of the survivors, then the debt ledger and the
   action dependencies. The latter two walks catch omissions in the union.
   Recheck payloads on the successor. Use bounded pages, shared transfer
   limits, progress deadlines and a 4,096-entry FIFO of exact dependency
   checks for this attempt. The cache is valid only while the candidate
   and survivors cannot evict or change identity.
6. Stop admitting bridge mutations and drain existing mutations. After
   electing publication, finish even if the client disconnects. Persist
   the exact successor prepare in the action database, publish membership
   by rename and directory sync, then commit the new receipt and resolve
   the attempt in the database. Switch the serving route and resume repair.
   A zero backlog alone cannot establish the health of the new replica.

## Recovery

| Durable observation | Required action |
| --- | --- |
| Envelope and predecessor without a matching index row | Revalidate the exact fresh intent and reconstruct the mask. |
| Active copy and matching predecessor | Strictly reopen with that slot masked. Resume the same attempt and recheck from the start. |
| Prepared successor and a published new membership | Finalize only the exact prepared successor and preserve outstanding tickets. |
| Prepared successor but the predecessor still selected | Abandon the candidate and keep the slot masked. Restoration requires the original volume. |
| Abandoned or restoring | Drain candidate activity and verify all original pins before restoring the predecessor. |
| Inconsistent receipts, pins or membership | Refuse startup or publication. Preserve all involved volumes for diagnosis. |

The procedure cannot install another candidate after abandonment if the
original is permanently missing. Keep that limitation visible to operators.
The authority is still one failure domain. Evidence and remaining gates
are in [verification](../VERIFICATION.md#live-same-port-mirror-replacement)
and [production requirements](../PRODUCTION.md#live-mirror-replacement-rollout).
