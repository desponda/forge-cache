# 0033. Protect large receipts before returning catalog capacity

## Decision

On a two-acknowledgement shared-large deployment, allow an operator to
activate the v5 catalog format explicitly. Keep the existing placement
and member identities. Advance the CONFIG revision and receipt serial
when changing protection or marks. Require every router and maintenance
tool to understand v5 before activation. Drain earlier requests and
downloads. A cancellation clears the current mark and never downgrades
the format.

Keep the v3 and v4 standard catalog encodings and limits unchanged.
Reusing their commands would make it possible to request an unprotected
withdrawal or a standard store sweep against the wrong owner profile.
The [large command](../LARGE_RECEIPT_PRESSURE.md) only supports protected
withdrawal. It accepts up to 16 exact, immutable receipt versions per
cohort, including small objects in the same catalog.

## Race at activation

An owner can acknowledge bytes while another router activates protection
or changes a mark. An existing receipt at the earlier placement does not
prove that a later acknowledgement can reuse it. Keep a final catalog
check after owner I/O even on a buffered duplicate that began before the
first serial was present. Fence both placement and the receipt version.
Accept the extra metadata work to avoid acknowledging withdrawn data.
A retried client must independently qualify for publication.

New action hits cannot depend on marked receipts. Ordinary CAS downloads
can still use them. After confirming the mark, the operator waits a full
60 seconds on a monotonic clock, revalidates it and scans action closures.
The transaction checks the current CONFIG, receipt versions, absence of
repair tickets and usage before returning quota and clearing the mark.
A new worker starts a new wait. This inherits the
[limits of the download window](0031-protected-withdrawal.md).

## Consequences

Deleting a catalog record releases no space on the underlying device.
Existing large stores require a contiguous committed prefix for interrupted
append recovery. The standard owner sweep could introduce interior holes.
Keep it unavailable for large stores. Returning 16 receipt slots per
minute at best cannot sustain a busy cluster. Measure higher-volume
withdrawal and separately prove how to reuse space while preserving
shared chunks, verified reads and restart behavior.
