# Shared-catalog inventory

Run `forge-service quorum-inventory CONFIG KIND LIMIT CURSOR` on the trusted
loopback catalog host. Use the original bootstrap file and the enrolled
`FORGE_MIRROR_ACKS` value. The command probes pinned voters and reads catalog
metadata. No router or owner needs to be reachable for a page.

Start with `-` for `CURSOR`. Use either `receipts` or `actions`, and a
limit from 1 through 64. For example, with the installed service on PATH:

```sh
forge-service quorum-inventory "$CONFIG" receipts 64 -
forge-service quorum-inventory "$CONFIG" actions 16 -
```

Continue with the exact `next_cursor` from the preceding report. A null
cursor means the scan has finished. Action pages can be shorter than the
requested limit and still return a cursor. Keep the complete scan for each
kind together. Starting again with `-` selects a new cut, so two separately
started scans can have different revisions.

| Field | Meaning |
| --- | --- |
| `schema` | `forge-quorum-inventory-v1` |
| `revision` | Historical etcd revision selected by the first linearizable read |
| `placement_revision` | CONFIG modification revision that fences the scan, including v3 receipt lifecycle updates |
| `generation` | Committed placement generation |
| `kind`, `entries` | Collection and its rows, ordered by raw digest then size |
| `remaining`, `next_cursor` | Rows left after this page and opaque continuation or null |

Every entry includes the lowercase SHA-256 digest in `sha256` and its
exact decimal `size` in bytes. Its `mod_revision` is the etcd modification
revision of that row at the scan's cut, encoded as an exact decimal string.
It can differ between rows even when the top-level `revision` (cut) and
`placement_revision` (CONFIG fence) stay the same.

The receipt list excludes the implicit empty CAS object. Action keys
describe the input action digest and size.
Action rows report decimal `result_bytes` for the ActionResult protobuf,
`charged_bytes` for the encoded payload counted by catalog quota, and
`record_bytes` for the full sealed value including its version and checksum.
They include `dependency_count`, decimal `dependency_bytes`, and
`closure_sha256` for the distinct sorted output dependency pairs. The closure
hash covers the bytes `forge-quorum-inventory-closure-v1` and a zero byte,
then each raw 32-byte digest and its big-endian eight-byte size. Result
protobufs, paths and commands stay out of the report.

The command verifies row counts, catalog record checksums and action closure
metadata. It does not read the physical replicas or re-expand Tree blobs. A
complete inventory can inform a reclamation review. Use a separate replica
and dependency audit before any mutation.

For v3 [receipt turnover](QUORUM_TURNOVER.md#enable-and-select-a-batch), a
receipt's `mod_revision` equals its creation revision. A later reupload
can create the same digest and size with a new row revision. The
read-only candidates report can suggest unreferenced receipts, while
mark and retire still check the exact cohort and current state.

For a standard catalog, conditional retirement with `quorum-retire-action`
passes the selected action row's `sha256`, `size`, and `mod_revision` as the
hash, size, and revision arguments. An inventory continuation can still show the old
revision after replacement. A concurrent replacement makes that old
revision fail the retirement comparison. Reopen inventory with `-` and
review the replacement before deciding whether to retire it. Record
`charged_bytes` from the same row to check the expected action quota debit;
do not substitute `result_bytes`, `record_bytes`, or the top-level cut
revision. For the end-to-end disposable procedure, including before/after
capacity evidence and ambiguity handling, see the [final action-retirement
check](TEAM_ACCEPTANCE.md#optional-retirement-of-one-action).
The generic command rejects large catalogs; for active two-ack shared-large
action pressure, follow [the separate procedure](LARGE_ACTION_PRESSURE.md).

## Failure handling

Success is exit 0 with one JSON object. Invalid cursors, a changed CONFIG,
unavailable metadata, corrupt rows or a compacted revision cause exit 1
without a page. Restart from `-` after a CONFIG change or compaction.
On v3 that includes a turnover fence even if generation and placement
stay the same. Ordinary publishes and action replacements leave the
scan on its original cut while CONFIG is unchanged. A cursor is
specific to the pinned catalog, collection and cut. It carries a checksum
for accidental damage. Treat it as a continuation within the trusted
operator workflow.

One invocation returns at most 32 KiB of JSON. Receipt reads use one bounded
range. Action reads use one sealed value per range, stopping after the
requested row count, the end of the range, or 4 MiB of accumulated sealed
value bytes. The final action can exceed that threshold by at most one
1 MiB payload plus its seal. The asynchronous deadline is 20 seconds. An
external process deadline also covers local file access and blocked stdout.
The cursor keeps no server-side reader or compaction lease.

## Verification

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --bin forge-service \
  'catalog::inventory::tests::'
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --test catalog_presence \
  inventory_smoke::quorum_inventory_stays_on_its_cut_and_refuses_stale_history -- --exact
```

The process fixture uses loopback catalog voters and checks historical
paging across an action replacement, two different row revisions at one
cut, and refusal after compaction or a changed placement fence.
