# Shared-catalog owner health

Use `quorum-health CONFIG` to check the pinned storage endpoints in the
shared catalog. Pass the original bootstrap configuration and use the
same acknowledgement policy as enrollment. The command reads the
catalog and probes owners directly. It can run while routers are serving
or stopped.

```sh
FORGE_MIRROR_ACKS=3 "$FORGE" quorum-health "$CONFIG"
```

On a two-copy catalog, use `FORGE_MIRROR_ACKS=2` for both health and
`quorum-status`. The standard Linux build uses loopback. In the isolated
[quorum guest lab](../test/guest/quorum/GUEST.md), use the `guest-lab`
binary from the router guest with the same enrolled policy:

```sh
FORGE_MIRROR_ACKS=2 "$FORGE" guest-quorum-health "$CONFIG"
```

The command opens no local cache store, changes no catalog state and
starts no repair or growth work. It checks Capabilities against the
exact pinned identities in the active layout and any prepared
destination. The owner probes share a two-second deadline within the
20-second command budget. Before emitting a report, the command
rechecks the catalog CONFIG revision. If the catalog read or recheck
fails, or the revision changed during probing, it exits with an error
and emits no report. In that case, make a separate invocation after
checking status. The command does not repeat the probe round.

## Read the report and exit status

Standard output contains a single JSON object when the revision check
succeeds.

| Field | Meaning |
| --- | --- |
| `schema` | `forge-quorum-health-v1` |
| `state` | `active` or `copying` |
| `revision` | Modification revision of the catalog CONFIG record |
| `generation` | Current active placement generation |
| `acks` | Enrolled acknowledgement policy, either 2 or 3 |
| `repairs` | Catalog-wide count of committed repair tickets at the sampled state |
| `groups` | Current active groups in placement order |
| `destination` | `null` in active state, or the one prepared group as it appears in the proposed appended placement |

Each group uses the [cluster-health format](HEALTH.md#reading-the-result).
It reports the group index, ordered ports, weight, bucket count,
responding-member count, and owner status and elapsed time. A group
status of `full` means all three probes passed. The other group statuses
are `one_unavailable`, `two_unavailable` and `lost`.

- **Exit zero with a report** means all active and destination probes
  passed. The catalog can still be copying or have repair tickets.
- **Nonzero with a report** means at least one pinned owner probe failed.
  Inspect the failed owners in both `groups` and `destination`.
- **Nonzero with no report** leaves owner health unconfirmed. Inspect
  standard error for a configuration, catalog or revision error.

A `copying` report describes a still-active placement and a separate
prepared destination. A responding destination can have an incomplete
copy. During copying, routing and write acknowledgement rules still
follow the [quorum growth protocol](QUORUM_GROWTH.md). The revision check
guards against mixing placement generations during probing. Owner
responses and the repair count can become stale immediately. Use known
payload reads and action checks to establish service behavior. Physical
replica completeness, disk space, and data integrity remain outside the
scope of a Capabilities probe.

## Recover from a failed sample

1. With no report, verify the configuration path and enrolled policy.
   Restore access to the intended pinned voter majority if needed. Run
   `quorum-status` and rerun health. A revision change can reflect prepare,
   activation or abort. Preserve the original configuration and stores.
2. With a degraded report, check the named listener, volume and owner
   logs. Restore the original pinned owner on its recorded port using
   `FORGE_REQUIRE_EXISTING_STORE=1`. Run health again and verify known
   acknowledged objects and actions through a healthy router.
3. If repair tickets remain, follow the [shared repair procedure](QUORUM.md#observe-and-recover-the-shared-repair-backlog)
   and verify repaired bytes. If the placement is still copying, use
   `quorum-status` for the exact CONFIG and worker revisions and follow
   the [interrupted append procedure](QUORUM_GROWTH.md#recover-an-interrupted-append).
