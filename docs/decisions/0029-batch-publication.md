# 0029. Publish concurrent CAS batches on a shared catalog

## Problem

Two routers can land disjoint objects on six owners and still compete
on one counter. Each new receipt must update catalog usage at the same
revision as its insert. Reading that counter again after every lost
compare gives other writers another round trip to advance it. A burst
can also exhaust the four transfer slots even when the caller already
holds one of the eight unary permits.

## Decision

The original limit below still applies to reads. [Decision 0038](0038-router-write-admission.md)
updates the write path for disk-backed owners.

A routed catalog batch read or update originally got up to 25 ms to acquire
owner slots. A later group or fallback shares the deadline. This adds no
owner permits, payload buffering or new transport retries.

After the owners respond, let one router combine full-copy receipt
publications. Start immediately when idle. The leader takes compatible
calls already waiting at the head, up to 60 entries before deduplication.
Each input must contain 1–16 different nonempty objects and name the same
placement revision. The queue holds at most 16 callers for up to 250 ms
before pickup. It retains digest and size pairs, never the body. On
overflow a full-copy caller can use the existing direct path. A batch
that needs a repair ticket has to acquire an exclusive turn and fails
closed on overflow. See [admission and errors](../QUORUM.md).

For a group, validate the receipt page once. Test eligibility and reserve
quota atomically for each caller in arrival order. Charge shared missing
keys once. A rejected caller contributes no writes. Compare the placement,
usage and missing keys in the transaction that publishes the accepted
receipts. A confirmed placement change requires fresh proof from each
caller. Cancelling before pickup removes a waiter. After pickup, timing
out or losing the leader cannot authorize a second publication.

## Use a failed compare as the next read

Keep the eight-attempt bound per page. After the first confirmed conflict,
receipt and ticket publication attempts two through seven ask the voter
to read exactly the same keys, CONFIG and USAGE if the compare fails.
The chosen transaction branch runs at a single revision. Validate the
cluster, voter, revision, row count, order, key identities and versions.
A failed compare proves a change. Reject an equal or older revision
relative to the immediately preceding attempt before installing any
configuration from a failed-compare reply. Consume this snapshot once through the ordinary configuration, accounting,
receipt and ticket checks. Every subsequent write still has its own
compares. The first attempt carries no extra operations and the last
cannot consume another snapshot. A timeout or malformed reply ends the
attempt without replay. No state passes between pages, routers or RPCs.

## Alternatives and limits

More transfer slots would raise the peak payload budget. Splitting the
usage counter would require a new quota protocol at capacity and during
retirement. A pause after repeated conflicts still lost publications in
two of eight outage trials. Extending admission to ByteStream violated
the existing saturation test. Keep streams and action updates out of
the group. Ordinary receipt commits can still use the failed-compare
read regardless of the upload transport.

This reduces contention without removing the shared counter. It adds
validation and queue management, and short one-client trials slowed
down. See the [matched measurements and outage checks](../VERIFICATION.md#concurrent-batch-publication).
Measure the next change on persistent disks with independent hosts,
including the single-client case and work near the catalog limit.
