# Seven-guest quorum boot entrypoint

Stage [guest.sh](guest.sh) as `/host/run.sh` in the disposable Linux initrd
and run it with `sh /host/run.sh`. The existing launcher provides
procfs, sysfs, `/tmp`, the read-only `/host` share, isolated virtio
links, one writable private virtio block device per VM, and serial
capture. Use BusyBox or equivalent with IPv4 and IPv6 `ip`, fractional
sleep, `timeout -k`, and ext4 mount support. The guests run as root in
the initrd and must have the virtio block and network and ext4 modules
available. Stage the role scripts and matching lab binaries on the
share. No role uses an external route.

| Kernel argument | Role and slot | Addresses |
| --- | --- | --- |
| `forgeid=1` | Router | `192.0.2.1/30`, `192.0.2.5/30`, `192.0.2.9/30`, `198.51.100.1/24` |
| `forgeid=2..4` | Owners 1–3 | `192.0.2.2/30`, `192.0.2.6/30`, `192.0.2.10/30` |
| `forgeid=5..7` | Voters 1–3 | `198.51.100.2/24`, `198.51.100.3/24`, `198.51.100.4/24` |

Use one `forgeid` per boot. If the launcher supplies a
`forgegroups` argument, it must be `forgegroups=2`. The router has
two interfaces. Attach `eth0` with MAC suffix `00` to the owners' bridge
and `eth1` with a nonzero suffix to the voters' bridge. Each other
guest has one interface named `eth0`. Assign addresses inside the guest entrypoint. The
host keeps both networks isolated. The entrypoint requires the exact
IPv4 roster and permits loopback and IPv6 link-local routing.

Supply `/host/settings` as one newline-terminated line containing
`fresh` or `reopen`, with no control files present at boot. Put
[router.sh](router.sh), [owner.sh](owner.sh), and [voter.sh](voter.sh)
under `/host`. The router uses `forge-service`, `quorum-probe`,
`quorum-audit` and `etcdctl`. Each owner uses `forge-service` and
`quorum-probe`. Voters require matching etcd and etcdctl, with the
version enforced by the [voter fixture](voters.md).

## Volumes and shutdown

Present each volume as a private ext4-formatted `/dev/vda`. Start
`fresh` on empty volumes. Start `reopen` on new boots with the exact
same slot-to-volume assignment, after all seven fresh guests finished
successfully. The entrypoint first inspects the volume mounted
read-only with journal replay disabled. It then mounts it read-write
with `noatime` and repeats the identity checks before starting a role.

The volume receipt binds a completed role and slot to its previous
boot ID. Reopen also requires the matching router configuration,
the owner's existing index and payload, or the voter's backend, WAL
and slot receipt. The entrypoint records the current boot as running
before dispatch and marks it complete only after the role returns
successfully. An unresolved running receipt fails reopen. This fixture
checks clean guest reopen, including the child-process faults injected
by the fresh phase. Role receipts cannot distinguish identical clones
or independently confirm a backing device's identity.

On successful exit the entrypoint syncs and unmounts the volume. Each
role has a 300-second outer budget and its own shorter polling and RPC
limits. The launcher must enforce an independent guest deadline and
reap any guest that fails to shut down. On failure save shared control
files, serial logs and the private volumes. Failed runs can retain
partially written state and a running receipt. Inspect an interrupted
volume before reuse and start measured repeats on a new volume set.
A complete receipt alone is insufficient for a successful phase.
Require the expected role completion line and clean guest exit.

## Launcher signals

The launcher starts all roles together, writes flags from the host
side of the share, and gates each flag on the corresponding live
serial line. The initrd supervisor emits its existing Linux ARM64
`uname -a` preamble. The entrypoint then prints
`id=N groups=2 boot=UUID` and the IPv4 stanza, forwards role stdout,
and leaves the exit marker to the supervisor.

| Observe | Publish | Phase |
| --- | --- | --- |
| Router `id=1 groups=2 boot=UUID`, all three `OWNER_READY`, and all three `VOTER_READY` | `go` | Both |
| `REQUEST_DOWN1` then `VOTER_DOWN slot=1` | `down1` after request, `stopped1` after down | Fresh |
| `REQUEST_DOWN2` then `VOTER_DOWN slot=2` | `down2` after request, `stopped2` after down | Fresh |
| `REQUEST_RESTORE` then both `VOTER_REJOINED` | `restore` after request, `restored` after both | Fresh |
| `REQUEST_OWNER_STOP` then `OWNER_STOPPED slot=3` | `stop_owner` after request, `owner_stopped` after stop | Fresh |
| `REQUEST_OWNER_RESTORE` then `OWNER_REJOINED slot=3` | `restart_owner` after request, `owner_restored` after rejoin | Fresh |
| `ROUTER_COMPLETE phase=PHASE` | `finish` once for all guests | Both |

The router guest checks for stale control flags again immediately before
printing its boot line. Wait for that line even when the owners and
voters report ready first. The router role waits for `go` before
initializing or opening its configuration. During the fresh phase,
the router, owner 3 and both stopped voters require wait status 137 for
their deliberately killed service children before advancing.

Wait for `OWNER_COMPLETE slot=N` from all owners and
`VOTER_FINISHED slot=N` from all voters. Capture the terminal guest
exit marker from the initrd supervisor after the script returns.
The reopen router finishes its exact 178-row catalog audit before
the shared `finish` marker. Each owner then reopens its store and
checks all three eight-record race ranges locally, in addition to the
original and unpublished companion ranges. Use the corresponding
ordered pins from the catalog audit to verify each direct receipt.
The [receipt verifier](../../../native/service/examples/quorum-guests/README.md)
checks the two phases, boot roster and role-specific evidence. The
seven guests still share one physical host and failure domain.
