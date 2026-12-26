# Reclaim old copies after a team cache expansion

A [live append](TEAM_CACHE.md#add-three-owners-without-stopping-the-pool)
copies the contents of moved buckets to a new group. Their old copies can
still occupy the previous group's disks. This procedure removes those
historical copies from one stopped owner while the routers and other
owners serve. Keep the original bootstrap. Use a trusted two-copy catalog
and standard dedicated owners. Start with a disposable deployment.

Only try this after a committed append. Generation 1 has no history.
Finish any [member rebuild](QUORUM_REPLACE.md), drain repairs and check
the remaining owners' headroom before stopping a source. Keep other
maintenance and placement changes out of this interval, including
[receipt turnover](QUORUM_TURNOVER.md) on v3. A second outage can
interrupt service. This procedure requires published receipts and
releases only owner-local space. Sweep after turnover handles copies
whose receipts have been retired.

## Identify and stop one original owner

This example follows the first team append on a cache with no member
substitutions. Confirm generation 2, active placement, six healthy
members and no outstanding repairs. If the generation differs, review
the history and use the current generation and member pins. Get the
64-character lowercase `expected_member` for port 19101 from the
[capacity report](QUORUM_CAPACITY.md).

```sh
ROOT=$HOME/.local/state/forge-team-cache
CONFIG=$ROOT/quorum.conf
BIN=$HOME/.local/bin
GENERATION=2
PORT=19101
OWNER_DIR=$ROOT/owner-1
./team-cache status
env -i PATH="$BIN" LC_ALL=C FORGE_MIRROR_ACKS=2 forge-service quorum-capacity "$CONFIG"
```

Set `SOURCE_PIN` to the reviewed value for that port. Keep the pool,
voters and all other owners running. Both preview and apply need
exclusive access to the source. A stopped source can cause temporary
repair debt for writes that still belong to its group.

```sh
systemctl --user stop forge-team-owner@1.service
CURSOR=-
env -i PATH="$BIN" LC_ALL=C FORGE_MIRROR_ACKS=2 forge-service \
  quorum-reclaim preview "$CONFIG" "$GENERATION" "$PORT" "$SOURCE_PIN" 8 2 "$CURSOR" "$OWNER_DIR"
```

The example considers up to eight victims and two inventory pages.
Allowed limits are 1–64 victims and 1–16 pages of at most 128 entries
each. Review the JSON object with schema `forge-quorum-reclaim-v1`.
Check the port, generation and each digest, size and current group.
The second group is numbered 1. Preview leaves the manifests and
segment intact. Its findings can become stale.

## Apply and verify

Use the same **input** cursor for the reviewed batch. Apply repeats
the checks and selects candidates from the locked owner.

```sh
env -i PATH="$BIN" LC_ALL=C FORGE_MIRROR_ACKS=2 forge-service \
  quorum-reclaim apply "$CONFIG" "$GENERATION" "$PORT" "$SOURCE_PIN" 8 2 "$CURSOR" "$OWNER_DIR"
```

Each victim must have a published receipt, no repair ticket for its key
and verified bytes at all three currently assigned pins. The two other
members of the source group must answer identity probes. The command
checks the placement revision again before local changes. It never
removes a current assignment, action, receipt or repair ticket.

On success use the apply report's `next_cursor` for the next preview.
A null value ends the scan. After failure, timeout or a lost report,
some removals may already be durable. Check the route and source identity,
resolve the reported failure and retry preview from the last **input**
cursor. Discard the cursor after any CONFIG revision change, including
a v3 receipt fence that leaves placement unchanged. The source lock is
released before report output. Confirm the process has finished its
storage work before starting another operation.

```sh
systemctl --user start forge-team-owner@1.service
./team-cache status
./team-cache summary
```

Check the original pin, routed results and direct stored bytes. Wait for
complete health and zero debt before considering another original member.
Keep an unchanged copy of the receipts and verify the assigned replicas
after each owner returns. Preserve the original disks if a check fails.

## Use interior space

On a dedicated standard owner, opt in to reuse whole free 4 KiB blocks
between live chunks. The service validates the member identity, scans
all extents and verifies live payloads before it reports readiness. This
adds startup I/O and an in-memory ownership index. A dirty tail, damaged
live data, stored actions or a placement receipt prevent startup. Investigate
the cause before using the [maintenance commands](MAINTENANCE_COMMANDS.md).
Do not truncate a file by hand.

For the installed team kit, [enable reuse per slot](TEAM_CACHE.md#enable-gap-reuse-on-one-stopped-owner).
Use matching service and helper versions. An older helper ignores the
marker. The default installation disables reuse.

For an independently managed owner, preserve its original limits,
directory, port and pin. Include these three settings on its next start.

```sh
FORGE_REQUIRE_EXISTING_STORE=1 FORGE_PREFILL_SOURCE=1 FORGE_REUSE_GAPS=1 \
  forge-service "$OWNER_DIR" "$PORT"
```

Do not run this command beside a managed service. Use only a CAS owner
with retention, directory outputs and explicit tracking disabled.
Keep the catalog on the routers. The dedicated owner refuses local
action updates. Omitting the reuse flag on the next strict reopen
restores ordinary append behavior without a format conversion.

New data still appends when possible. At the segment byte limit the
owner can place an eligible item's missing chunks together in one
audited gap. The item must fit within 4 MiB. A group may put at most
64 new chunks totaling 4 MiB into the gap. A live reader, a fragmented
gap, object or part exhaustion, or a filesystem limit can still prevent
a write. Keep headroom for repair. Verify the exact bytes and the
segment length again after a cold restart.

## Cost and limits

The limits bound selection and destination requests. A nonempty batch
also performs a full source ownership and payload audit. The ownership
map is bounded by the standard store's part limit. Trimming after removal
rechecks the extent index under the same lock and avoids a second full
payload read. A retry with no victims and a pending tail needs a fresh
audit before truncation.

`logical_bytes` counts selected object lengths. Shared chunks can remain
live. `trimmed_bytes` counts bytes truncated from the end of the segment,
including any earlier unpublished suffix. It can be zero even after a
successful apply. Check filesystem space separately. Interior gaps,
database pages and catalog history can still occupy disk. The procedure
does not expire receipts or provide automatic eviction.
