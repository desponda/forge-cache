# Retire unused receipts in a shared-large catalog

Use this from the trusted loopback catalog host when a shared-large catalog
is nearing its receipt limit and exact receipts are no longer needed by any
ActionResult. It frees catalog receipt slots only. It does not delete owner
data, delete ActionResults, or recover owner volume space. For action-row
pressure, see [large action pressure](LARGE_ACTION_PRESSURE.md). For a full
owner volume, check [owner capacity](QUORUM_CAPACITY.md). After a confirmed
retirement, [sweep one stopped owner](LARGE_VOLUME_REUSE.md) to recover
eligible space. Use [replacement](QUORUM_REPLACE.md) for a lost volume.

This opt-in applies only to a shared-large catalog with the supported
two-acknowledgement policy. It covers ordinary small receipts and large
receipts through `LARGE_OBJECT_LIMIT` (134,217,728 bytes). The standard
`quorum-turnover` commands remain for standard catalogs. `quorum-large-turnover` supports only protected withdrawal. It has no
`enable` or `sweep` operation.

## Prepare the catalog

Before changing CONFIG, pause clients and drain outstanding requests on all
routers. Let clients finish downloads from earlier ActionResults. Stop older
Forge roles and maintenance processes, then reopen the same catalog and
stores only with binaries that understand the protected shared-large
format. The opt-in writes the `forge-catalog-routes-v5\0` outer magic.
Older binaries refuse it. Once enabled, do not roll back to an older binary.
Cancellation preserves v5. Keep the voters and compatible routers online.
Resume clients only after protected status is confirmed. Protection is
explicit and not enabled by default.

Use the original bootstrap file and enrolled acknowledgement setting. Stop
topology changes and other receipt maintenance. Require `quorum-status` to
show the expected active generation and ordered ports, `acks` equal to 2
and `repairs` equal to zero. Require `quorum-capacity` to exit successfully
with `complete` true. Compare each `expected_member` with the enrolled pins
and check owner capacity. These commands use a voter majority. Check each
[voter](QUORUM.md) separately. Stop during a placement transition or if
any observation is incomplete or uncertain.

```sh
export FORGE_MIRROR_ACKS=2
"$service" quorum-status "$CONFIG"
"$service" quorum-capacity "$CONFIG"
```

Set `GENERATION` and `REVISION` from status, using the CONFIG `revision`.
Expect `protected grace_seconds=60` from activation. Read status again for
`retirement_grace_seconds: 60`, the same generation, an advanced CONFIG
revision and an empty mark. If the response is lost, inspect status before
retrying.

```sh
"$service" quorum-large-turnover protect "$CONFIG" "$GENERATION" "$REVISION"
"$service" quorum-status "$CONFIG"
```

## Select and mark exact receipts

With no active mark, inspect candidates and the bounded read-only plan. Each
command accepts a canonical limit from 1 through 16. Their JSON matches the
corresponding standard `quorum-turnover` reports. Candidate and plan scans
are read-only and have a five-minute deadline.

```sh
"$service" quorum-large-turnover candidates "$CONFIG" 16
"$service" quorum-large-turnover plan "$CONFIG" 16
```

Refresh `REVISION` from status and compare it with `placement_revision`
in the plan. Choose only exact receipt rows that are unreferenced by every authenticated
action dependency closure and have no repair ticket. A selected receipt must
have a positive size no greater than 128 MiB. Mark one to 16 exact
`HASH SIZE CREATED` triples using the latest generation and CONFIG revision.
Set `HASH`, `SIZE` and `CREATED` to the row's lowercase `sha256`, decimal
`size` and `created_revision`. Use distinct digests. Marking checks receipt
versions and ticket absence. Only the later retirement scan proves the
selected rows have no action references.

```sh
"$service" quorum-large-turnover mark \
  "$CONFIG" "$GENERATION" "$REVISION" "$HASH" "$SIZE" "$CREATED"
"$service" quorum-status "$CONFIG"
```

Compare all entries in `marked_receipts` against the selected cohort,
including each `mod_revision` against its `created_revision`. Refresh
`REVISION` from this status for either `retire` or `cancel`.

A mark suppresses new action hits that depend on the selected receipts.
Ordinary CAS reads remain eligible. A reference admitted between preview
and marking can block retirement. Resolve the reference or cancel the
mark. Avoid substituting an entry from a different inventory cut.

## Retire, cancel, and recover

Run `retire` with the exact current generation and CONFIG revision. After
admitting the exact marked cohort, it waits a full 60 seconds on the command
process's monotonic clock, then scans all action closures and reconciles
action usage at a fresh cut. It rechecks the cohort, fences and repair-ticket
absence before committing. The retirement scan has a five-minute deadline.
Each invocation starts a new full wait. A client holding an earlier
ActionResult might still have a deferred download after that interval.
A scan timeout precedes the mutation. A lost transaction reply can follow
a successful commit.

```sh
"$service" quorum-large-turnover retire "$CONFIG" "$GENERATION" "$REVISION"
"$service" quorum-status "$CONFIG"
"$service" quorum-inventory "$CONFIG" receipts 64 -
"$service" quorum-capacity "$CONFIG"
```

After `retired=N`, follow `next_cursor` through the receipt inventory.
Require a complete scan before concluding a row is absent. Check that the
mark is empty, the generation and pins are unchanged, and the revision
advanced. Each removed receipt releases one slot at commit. Writers can
consume that capacity immediately. Withdrawal leaves action rows and
owner bytes untouched. Routed reads require a current receipt even if
a copy remains in storage.

If retirement is interrupted or its reply is lost, read status and a fresh
receipt inventory before doing anything else. If the mark and rows remain,
confirm the original fences and exact cohort still match before retrying.
The 60-second wait starts over. If the mark is empty and selected rows are
absent, confirm the committed accounting. To retain the selected receipts,
cancel the exact current mark with its CONFIG revision.

```sh
"$service" quorum-large-turnover cancel "$CONFIG" "$GENERATION" "$REVISION"
```

Cancellation clears the mark but keeps the v5 format and receipt bytes. A
changed CONFIG revision, compacted scan, unavailable voter, malformed
record, changed row, or uncertain result requires fresh status and a new
selection. Never remove owner files or edit catalog data directly.

## Evidence limits

The plan and inventory describe catalog records and logical receipt bytes.
They do not measure physical device writes, owner free space, or bytes freed.
Keep owner capacity and physical storage accounting separate. The [real-voter checks](VERIFICATION.md#protected-large-receipt-retirement)
exercised one complete retirement with the full grace period. With at most
16 rows per mark, even zero scan time would permit only 16 retirements per
minute. This is a manual procedure for a bounded catalog.
