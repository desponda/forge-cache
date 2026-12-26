# 0030. Recover a lost data volume under a fresh identity

## Decision

Keep the catalog and bootstrap independent of the payload disks. Give each
owner its own filesystem and durable identity for the lifetime of that
volume. A new disk at the same address has a **new** identity. Use
[replacement and rebuild](../QUORUM_REPLACE.md) to change it without
changing bucket assignments, invalidating unrelated actions or stopping
the routers. This is an explicit operator transition.

Strict reopen handles an intact disk after restart. Recreating an empty
store under the old identity would incorrectly credit it for earlier
writes. Treating any missing mount as a fresh volume could also fill a
machine's root filesystem. Keep automatic enrollment out of startup.

The large catalog uses the same conditional membership change for both
original and appended groups. A replacement-aware reader validates the
new placement format. Roll out compatible readers first. Require the
expected generation, port, retired identity and fresh identity. Confirm
the two survivors and empty candidate. Resume a selected rebuild against
that exact identity and worker revision. Reject a returning retired disk.
Check the repair queue even after a successful copy.

## Qualification boundary

A Linux owner can use a local SSD filesystem. The loopback trials cover
[process loss and empty storage](../QUORUM_REPLACE.md#exercise-original-and-appended-slots).
They do not exercise a cloud instance lifecycle, drive firmware, physical
host loss or zone routing. The shared profile currently has a limit of
32 permanent replacements across the catalog. Short-lived fleets need
a tested way to renew that history or migrate before exhaustion.

For an independent-host trial, place each member of a group on a separate
host. Keep a persistent majority for the three metadata voters. Give the
routers separate scratch space and bound the rebuild worker separately.
Observe the following sequence with a fixed workload and client address.

1. Start with a healthy group. Capture the known action outputs, assigned
   owners, device counters, available space and outstanding repairs.
2. After a metadata-only hit, remove one owner and its volume. Download the
   outputs and compare bytes. Keep an unrelated group busy and measure
   errors, retries, stalls and useful throughput while no spare is ready.
3. Confirm that an absent or empty path cannot enroll itself. Supply a
   clean volume, select a fresh identity, interrupt the copy and resume.
   Repeat with pressure on the surviving disks and a saturated router.
4. Verify each assigned copy without router RAM, drain repair debt, reject
   the stale disk and reopen cold. Record how long service was impaired
   and how long redundancy took to restore. Repeat during online expansion
   and account for refusals under its stricter write policy.

A second outage in that group can exceed the supported policy. Two
acknowledgements still require a third copy to be repaired. New actions
require all their dependencies at all three owners. Count declined writes
and interrupted downloads even if the next build succeeds.

## Compare equal service levels

Compare local SSDs with persistent volumes using the same clients,
dataset, offered load, chunking settings and protection level. Alternate
arm order. Include cold, warm, churn, owner loss and recovery. Keep
[device writes](../MEASURING_WRITES.md), transferred bytes, replicated
payload, free headroom and logical cache contents separate.

Divide total cache and execution spend in a window by the number of
successful builds. Charge failed attempts and spare capacity to the same
window. Report unknowns if attribution or a denominator is missing.
Measure inter-zone traffic, repair and rebalancing explicitly. For
compute-weighted hits, use matched execution samples with known durations
and state their coverage. An action count alone cannot establish compute
or currency savings. A predicted saving is not a bill.

Evaluate a cheaper copy policy only after defining what a successful
lookup promises for the full output set and its download window. A
single disposable copy of one shared dependency can invalidate many
results. Measure marginal physical bytes freed after sharing and the
rebuild cost of those results before changing retention.
