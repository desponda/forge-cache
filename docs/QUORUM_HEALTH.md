# Shared-catalog owner health

Run `quorum-health CONFIG` on the trusted catalog host with the original
bootstrap file from enrollment. The Linux command uses loopback and
requires access to the pinned metadata cluster for linearizable reads.
It probes owners directly while routers are serving or stopped.

```sh
FORGE_MIRROR_ACKS=3 "$FORGE" quorum-health "$CONFIG"
```

The default acknowledgement policy is three. If the catalog was enrolled
with two, set `FORGE_MIRROR_ACKS=2` on both health and `quorum-status`.
A mismatched policy fails before owner probing. Use an operator shell
with owner and serving-router settings unset, including
`FORGE_REQUIRE_EXISTING_STORE`, `FORGE_INVENTORY_PORT` and
`FORGE_FRONTEND_RAM_BYTES`. Health is read-only and runs without opening
a local cache store.

For the isolated guest lab, use the `guest-lab` build in the router guest.
It uses the lab's fixed voter and owner network layout and the same
enrolled acknowledgement policy. See the [guest procedure](../test/guest/quorum/GUEST.md).

```sh
FORGE_MIRROR_ACKS=3 "$FORGE" guest-quorum-health /data/quorum.conf
```

## Read the report and exit status

The command reads CONFIG, probes every active and prepared owner with its
exact enrolled identity, then reads CONFIG and the repair count again.
Each invocation runs one probe round. All owner probes share one two-second
deadline. The 20-second timeout covers asynchronous catalog access, probing
and the final revision check. It cannot interrupt synchronous reads or syncs
of the bootstrap file and directory. Writing the report is outside that
timeout. Set a separate process deadline in the monitor for stalled local
storage or blocked output.

| Process result | Standard output | Meaning |
| --- | --- | --- |
| Exit 0 | One JSON object | Every active and prepared owner probe passed. The catalog can still be copying or have repair tickets. |
| Exit 1 with a report | One JSON object | At least one owner probe failed. Inspect owner statuses in both `groups` and `destination`. An owner probe timeout can appear here. |
| Exit 1 before a report | Empty | Configuration, catalog access, topology validation, an exceeded observation deadline or a changed CONFIG revision prevented a report. Use standard error to distinguish them. |

| Field | Meaning |
| --- | --- |
| `schema` | `forge-quorum-health-v1` |
| `state` | `active` or `copying` |
| `revision` | Modification revision of the catalog CONFIG record |
| `generation` | Current active placement generation |
| `acks` | Enrolled acknowledgement policy, either 2 or 3 |
| `repairs` | Catalog-wide count of committed repair tickets from the final snapshot |
| `groups` | Active groups and their bucket counts in the current placement |
| `destination` | `null` when active, or the prepared group and its bucket count in the proposed placement |

Each group reports its zero-based index, ordered ports, weight, bucket
count, responding-member count, and each owner's status and elapsed
milliseconds.
Group statuses are `full`, `one_unavailable`, `two_unavailable` and `lost`.
An owner returning `ok` accepted the pin and returned the matching
identity with a complete successful Capabilities response. The JSON
omits owner identities. See the [owner status definitions](HEALTH.md#reading-the-result).

In a `copying` report, the current groups and prepared destination show
different placement maps. The current counts still cover the full
active map. A responding destination can have an incomplete copy.
A prepare or abort can advance CONFIG revision while leaving generation
unchanged. A change to CONFIG during probing discards the whole report.
Ordinary object and action writes can advance the catalog's overall
revision without changing CONFIG. The repair count and owner observations
can become stale immediately. See the [quorum growth protocol](QUORUM_GROWTH.md).

## Monitor and respond

Capture stdout, stderr and the exit code separately so a degraded report
survives the nonzero exit. For a single sample with `FORGE`, `CONFIG`
and the enrolled `ACKS` set, use GNU `timeout` to allow 30 seconds before
termination and a further five seconds before a forced stop.

```sh
(
  umask 077
  sample=$(mktemp -d) || exit 1
  if FORGE_MIRROR_ACKS="$ACKS" timeout -k 5s 30s "$FORGE" quorum-health "$CONFIG" \
      >"$sample/health.json" 2>"$sample/stderr"; then
    result=0
  else
    result=$?
  fi
  printf '%s\n' "$result" >"$sample/exit" || exit 1
  printf '%s\n' "$sample"
)
```

1. In automation, keep one sample in flight per catalog and set a bounded
   retention period. Accept a report only if stdout contains exactly one
   complete object of the expected schema. Preserve the exit code even
   when JSON is present. Treat timeouts, unexpected exit codes and
   incomplete or malformed reports as unconfirmed samples. A task blocked
   in kernel I/O can outlive the deadline. Wait for it to exit before
   starting another probe.
2. For a missing report, check stderr, the bootstrap path and the
   enrolled policy. Restore access to the original voter majority if
   needed. Run `quorum-status` with the same CONFIG and policy before
   taking a fresh sample. If the diagnostic names a changed placement,
   use the new status to establish whether prepare, activation or abort
   occurred. In the guest lab, use `guest-quorum-status`.
3. For degraded JSON, inspect the named listener, volume and owner logs.
   Reopen the original pinned owner on its recorded port with
   `FORGE_REQUIRE_EXISTING_STORE=1` when restoring a stopped owner.
   Rerun health and verify known acknowledged blobs and actions through
   a client router. Follow the [repair procedure](QUORUM.md#observe-and-recover-the-shared-repair-backlog)
   for outstanding tickets.
4. For a placement still copying, use `quorum-status` to obtain the
   exact CONFIG and worker revisions. Follow the
   [interrupted append procedure](QUORUM_GROWTH.md#recover-an-interrupted-append)
   before any mutation. Keep the original bootstrap file and volumes.

A passing Capabilities sample establishes endpoint reachability and
identity for the sampled placement. Router reachability, usable disk
space, physical replica completeness and payload integrity require
separate checks.
