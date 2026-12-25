# Quorum growth guest lab

This fixture appends one weight-one owner triple to a three-owner catalog,
then verifies the resulting two-group placement. The warm loopback drill
runs all processes in one disposable Linux guest. The ten-guest drill uses
six owner guests, three voter guests, and one control guest. Its second
phase boots the retained volumes and repeats routed and direct readback.

Use an offline guest environment with matching Linux executables, a kernel
and initrd with procfs, sysfs, ext4, virtio block and network support, and
a BusyBox shell with `ip`, fractional `sleep`, `timeout -k`, `base64`,
`od`, and `sha256sum`. The ten-guest mode also uses virtiofs. Start with
empty private ext4 volumes. The scripts accept ext4's empty `lost+found`.
Keep traffic inside the lab networks.

Build the service and the probe for the guest architecture from the same
checkout. Use a matched etcd and etcdctl pair, pinned to the lab's
[documented version](../quorum/voters.md). Record the source revision and
binary hashes with the run.

```sh
CARGO_BUILD_JOBS=1 cargo build --offline --locked --release \
  --manifest-path native/service/Cargo.toml --features guest-lab \
  --bin forge-service --example quorum-growth-probe
```

## Warm loopback drill

Stage the [runner](run.sh) as `/host/run.sh`, the [abort drill](abort.sh)
as `/host/abort.sh`, and the four executables as `/host/forge-service`,
`/host/quorum-growth-probe`, `/host/etcd`, and `/host/etcdctl`. In the
disposable guest, bring loopback up and mount its empty writable ext4 volume
at `/data` before calling the runner.

```sh
sh /host/run.sh
```

The runner owns its local children. Routers bind 19000 and 19001, owners
bind 19101 through 19106, and voters bind client ports 19201 through 19203
and peer ports 19301 through 19303, all on loopback. The immutable
bootstrap is `/data/catalog.conf`. The runner saves the timeline, original
and versioned catalog records, probe receipts, and child logs under
`/data/evidence`. Allow at most 900 seconds for the outer guest deadline.
The runner uses a 780-second internal budget and shorter per-job limits.

This mode additionally runs two prepare/abort attempts before growth. It
checks that a stale revision and wrong triple are refused, that abort
can complete with a destination owner stopped, and that all 160 seeds
remain readable. It strictly reopens that owner before continuing. Expect
two recorded aborts and a terminal
`QUORUM_GROWTH … complete seeds=160 traffic=96 verified=256` after all
local children have stopped. Require exit zero and retain the evidence
directory. This mode reopens processes in one running kernel.

## Pending destination loss on loopback

Run `batch-first` or `stream-first` in a single disposable Linux guest
with the [warm loopback setup](#warm-loopback-drill). Use a fresh guest and
a separate, empty writable ext4 disk mounted at `/data` for each mode.
Keep the previous disk and console when repeating a run. The runner refuses
a populated `/data`.

From the checkout, stage the matching guest-architecture Linux binaries
and two scripts below in the private share that the launcher mounts
read-only at `/host`. Set `FORGE` and `PROBE` to `forge-service` and
`quorum-growth-probe` from the same checkout. Ordinary loopback builds
suffice. Set `ETCD` and `ETCDCTL` to matching 3.7.5 executables, and
`SHARE` to the existing staging directory.

```sh
growth=test/guest/quorum-growth
install -m 0755 "$FORGE" "$SHARE/forge-service"
install -m 0755 "$PROBE" "$SHARE/quorum-growth-probe"
install -m 0755 "$ETCD" "$SHARE/etcd"
install -m 0755 "$ETCDCTL" "$SHARE/etcdctl"
install -m 0644 "$growth/run.sh" "$SHARE/growth.sh"
install -m 0644 "$growth/pending-loss.sh" "$SHARE/pending-loss.sh"
```

Inside the guest, mount procfs, bring IPv4 loopback up, and mount the
guest's fresh ext4 volume at `/data` if startup has not already done so.
Use the same loopback port roster and deadline as the warm drill. Run
one mode per guest. The first invocation uses a batch write to trigger
the abort.

```sh
sh /host/growth.sh batch-first
```

On a separate fresh guest and disk, use the streaming trigger.

```sh
sh /host/growth.sh stream-first
```

If the initrd launches `sh /host/run.sh` without arguments, use a
launcher wrapper at that path to run the selected command after guest
setup. These modes source `/host/pending-loss.sh` and set
`FORGE_MIRROR_ACKS=2` on their Forge catalog commands. The six owners,
three voters and two routers all run inside the one guest. Require exit
zero and preserve `/data/evidence`, the console, the source revision and
binary hashes. [Expected receipts and recorded runs](../../../docs/QUORUM_DRILL.md#pending-destination-loss-and-retry)

## Ten-guest topology

The host supplies ten independent ext4-formatted virtio disk images,
presented to the guests as `/dev/vda`. The initrd mounts the read-only
virtiofs share at `/host` and calls `sh /host/run.sh`. For this mode, stage
[vm/boot.sh](vm/boot.sh) as `/host/run.sh`, [run.sh](run.sh) as
`/host/growth.sh`, and [owner.sh](vm/owner.sh), [voter.sh](vm/voter.sh),
and [reopen.sh](vm/reopen.sh) alongside the same four executables.
Keep `owner.sh` and `voter.sh` together because the voter sources their
shared lifecycle functions.

Set one `forgeid=N` and `forgegroups=3` per guest. The reference launcher
also uses `console=hvc0 quiet rdinit=/forge-init panic=0` and captures one
serial log per guest. Only the control guest joins all three private
networks. Each other guest has one NIC named `eth0`. Keep slot-to-NIC and
slot-to-volume assignments stable across phases.

| Network | Guest IDs and roles | Control addresses | Role addresses and ports |
| --- | --- | --- | --- |
| 0 | 2–4, owners 1–3 | `192.0.2.1/30`, `192.0.2.5/30`, `192.0.2.9/30` | `192.0.2.2:19101`, `192.0.2.6:19102`, `192.0.2.10:19103` |
| 1 | 5–7, owners 4–6 | `192.0.2.13/30`, `192.0.2.17/30`, `192.0.2.21/30` | `192.0.2.14:19104`, `192.0.2.18:19105`, `192.0.2.22:19106` |
| 2 | 8–10, voters 1–3 | `198.51.100.1/24` | `198.51.100.2–4/24`, client ports 19201–19203 and peer ports 19301–19303 in order |

Guest 1 is the control guest. Its control-facing MACs are
`02:46:43:00:01:00`, `02:46:43:00:01:01`, and `02:46:43:00:01:02` for
networks 0, 1, and 2. The boot script selects interfaces by these MACs
regardless of Linux enumeration order. The reference launcher assigns
`02:46:43:00:GG:II` to the other guests, where `GG` is the guest ID in hex
and `II` is the guest ID minus two in hex. Each storage owner accepts its
paired control source address. The host switch connects only the fixed
guest links and does not attach them to a host interface or an uplink.

### Stage and boot each phase

The repository supplies the guest roles and control scripts. Bring an
external launcher and Linux guest image satisfying this contract. The
[loopback drill](#warm-loopback-drill) needs only one guest. The original
ten-guest run used an arm64 Alpine 7.3.9-0-virt kernel with a local
initramfs and a host launcher built for Apple Virtualization. Their SHA-256
digests identify the historical environment. These binaries are not part
of a clean checkout.

| Historical input | SHA-256 |
| --- | --- |
| Image | `9704c5270982d8e4fabf85a9aa3a0457c130c582be47ec1b8396e784486a779a` |
| initrd | `6a19c41a1bf19195d0aef728cea9907b80e181084be5648ed009f7e9c9045a1b` |
| scale | `52e16795861f231130453380482267686b73da4a0d3889438e4a21712b6427e5` |

The reference invocation was `./scale 3` from the phase directory. That
directory contains `scale`,
`Image`, `initrd`, `bin/` for the read-only guest share, and
`images/nodeN/disk.img` and `nodeN.log` for each guest from 1 through 10.
Create empty serial logs before launch and capture launcher stdout and
stderr separately. Use a separate phase directory and fresh signal files
on each boot. Stage executables and scripts from the reviewed revision
in both phase directories.

Set `bin/settings` to one newline-terminated line containing `fresh` for
the initial boot or `reopen` for the cold boot. Omit `bin/go` and
`bin/stop` at boot. After a successful fresh phase and terminal guest
exits, boot the exact retained disk set for `reopen` in the same slot order.
Keep the original `/data/catalog.conf` on the control volume.

| Observe in the phase's live serial logs | Host action |
| --- | --- |
| `CONTROL_READY phase=PHASE boot=UUID`, six matching `OWNER_READY`, and three matching `VOTER_READY` | Atomically publish `bin/go`, seen as `/host/go`. |
| `CONTROL_COMPLETE phase=PHASE boot=UUID` | Publish `bin/stop`, seen as `/host/stop`. |
| Missing readiness, failed receipt, or nonzero guest exit | Fail the phase, stop and reap the guests under the launcher deadline, and retain the serial logs, markers, and volumes. |

The boot script dispatches `sh /host/owner.sh SLOT PHASE` for owner slots
1–6 and `sh /host/voter.sh SLOT PHASE` for voter slots 1–3. Only the
launcher writes signals. The control guest waits up to 70 seconds for
`go` and then runs `sh /host/growth.sh guest` on fresh boot or
`sh /host/reopen.sh` with no arguments on reopen. The reference host
launcher caps each phase at 310 seconds. Owner and voter scripts enforce
their own 330-second wait budget with shorter startup and shutdown limits.
The cold verifier caps each routed and direct probe at 90 seconds.

Require the control completion line, one `OWNER_COMPLETE` per owner slot,
one `VOTER_COMPLETE` per voter slot, and an exact `FORGE_VM_EXIT=0` from
the initrd supervisor for every guest. The role lines precede final sync
and unmount. Owner shutdown requires status 0. Voters accept wait status 0
or 143 from requested SIGTERM and validate the persisted backend and their
saved voter identity on reopen. The owner and voter receipts also bind each
role to its slot and require a new boot ID. While serving, the daemon log
budget is 8 KiB. Each voter has a separate 16 KiB shutdown allowance for
messages such as unsuccessful leader transfers as peers stop. Owners have
one 8 KiB limit including shutdown.

## Read the receipts

The default warm loopback drill and the fresh ten-guest run each seed
IDs 0–159, start the copier, and
check ID 44 on all three new owners while the same prepared CONFIG
revision remains pending. Each then kills the claimed worker and confirms
its durable claim remains. The successor must claim a newer worker
revision. Duplicate growth and stale takeover requests must fail.

For traffic IDs 160–254, the probe emits `traffic_begin` before each
operation and `traffic_verified` after CAS and action acknowledgements
and exact readback through the opposite router. The runner requires a
complete pair after its fence and reads the still-identical prepared
CONFIG revision after observing that pair. It then requires an explicit
missing item for ID 105 on at least one new owner. No client writes that
seed again. The runner next verifies it on all three new owners and checks
the same pending revision. This orders a client acknowledgement before
new copy progress and activation. It gives no timestamp for simultaneous
device I/O. A separate ID 255 operation starts after the committed-route
fence. The complete cohort is checked again after both router processes
restart.

| Check | Required evidence |
| --- | --- |
| Warm full routed `verify` | 256 items, 512 routes, 67,108,864 logical payload bytes |
| Warm direct reads for seeds, traffic, and ID 255 | 480, 285, and 3 copies respectively, with 84, 43, and 1 items assigned to the incoming group |
| Cold catalog | Active generation 2, owner weights `[1,1]`, 256 objects, 256 actions, and no active worker claim |
| Cold routed `verify` | Both loopback routers at 18101 and 18102, all 256 IDs, 512 routes |
| Cold `guest-direct` | IDs 0–255, 768 active owner copies, 100,663,296 logical payload bytes, and 128 incoming-group assignments |

Receipts use schema `forge-quorum-growth-probe-v1`. Require probe exit
zero as well as the expected summary. The direct audits compare all six
observed owner identities to the ordered pins decoded from the catalog.
See the [probe schema and commands](../../../native/service/examples/quorum-growth-probe/README.md).

The cold control guest compares the retained bootstrap fingerprint and
published catalog state before and after its read-only checks and waits
for both router processes to exit cleanly. It emits
`QUORUM_GROWTH_REOPEN_COMPLETE` with its boot ID, bootstrap SHA-256,
published CONFIG revision, and the four fixed verification counts. Match
the cold bootstrap hash to the fresh control's hash, the cold revision to
the fresh `/data/evidence/route-committed.revision`, and the phase boot
IDs to the expected new boots. Preserve both phases' logs and the exact
slot mapping with those comparisons.

The cold phase verifies survival across orderly guest shutdown and a
new kernel boot on retained volumes. The lab shares one physical host.
Power loss, independent host failure, and sustained production traffic
remain separate [production gates](../../../docs/PRODUCTION.md).

For the opt-in combined owner and voter outage profile, use the
[ten-guest recovery procedure](vm/OUTAGE.md). It keeps this default drill
unchanged and requires an explicit host marker in both boot phases.
