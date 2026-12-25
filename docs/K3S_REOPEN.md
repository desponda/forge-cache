# Offline K3s volume reopen and recovery

The lab used ARM64 Linux 7.3.9 guests running K3s
`v1.37.4+k3s1` and containerd `2.3.8-k3s1`. Each guest used a
separate virtual volume on the same physical host. The two smokes
cover different boundaries. The chart test replaces one pod on a
retained claim. The four-guest test loses one owner, restarts the
authority pod, and drains repair debt when the owner returns.

## Prepare a disposable lab

Use only the offline guest fixture with fresh K3s state, private guest
links, and dedicated local-path backing volumes. Preload the ARM64 K3s
air-gap archive and the local-path provisioner and helper images. The
fixture stages local archives in the guest's K3s image directory before
server startup. Provide a shell and `timeout` with `-k` support. Keep
the guest's K3s kubeconfig inside the guest. Both
runners pass that file and `https://127.0.0.1:6443` explicitly on every
API request. Neither uses the host's active Kubernetes context.

Build the tools for Linux ARM64 from locked local dependencies. Put
`guest-k3s` on `PATH` in both the single-guest chart lab and the
four-guest control guest. It can run from the private share. The lab image
must include both the service and `/usr/local/bin/guest-load`. Build
the service with `guest-lab` for the four-guest fixture.

```sh
CARGO_BUILD_JOBS=1 cargo build --offline --locked --release \
  --manifest-path native/service/Cargo.toml --features guest-lab \
  --bin forge-service --example guest-load --example guest-k3s
```

Preload the lab image under `docker.io/library/forge-cache:rust-dev`
in every participating guest. Both manifests use `imagePullPolicy: Never`.
For the chart's shell-based reopen init container, use the shell-enabled
ARM64 OCI archive with BusyBox `/bin/sh` and its musl loader as well as
the two Forge binaries. The historical chart run used archive SHA-256
`c8d78e488889aa095980ed4180aae1b1017b41895ad9590d2579ce1de24fcaa5`.
Keep distinct archives using the same tag out of the same guest boot.
The [stock image recipe](../deploy/Dockerfile) uses a Debian runtime
and does not include `guest-load`. The evidence uses local lab images.
No image was published.

## Foreground traffic and repair

Run the [pod-loss drill](../test/k3s/traffic/README.md) on a fresh
four-guest lab after staging the control tools. Keep this trial separate
from the fixed 48-blob recovery fixture. The foreground client checks
all acknowledged writes on a fresh channel, then exits before the router
is replaced. Repair status alone cannot establish that any particular
owner has the right bytes. The control guest checks each repaired owner
over its own private link.

The first traffic run acknowledged five writes and observed three
outstanding repairs across restart. A busy status reader after the cold
check prevented a final count. That trial remains incomplete. The next
run allowed bounded retries of the busy response and recovered six of
six writes. Adding the per-owner check produced the following results
on a fresh volume set.

| Check | Observed |
| --- | --- |
| Active traffic | 32 seed blobs of 128 KiB, six full seed sweeps, six write attempts, six exact acknowledgements, no client-reported outage |
| Confirmed absence | One new write dispatched, acknowledged and read back after the owner-absence fence |
| Router replacement | Four repairs pending on both sides of the planned gap, all 32 seeds and six writes readable with the owner absent |
| Repair | Four obligations cleared, 38 exact reads per owner, 114 of 114 expected copies verified |
| Return to traffic | One further sweep and one acknowledged write with a fresh final audit and zero repair debt |

The Linux, K3s and containerd versions matched the recovery lab. The
control guest used the client changes in `940fae6` and the driver in
`f95dd1c`. The preloaded service was the earlier local recovery image.
The host bridge counted 71,202 packets sent and zero dropped. A fence
orders observations. A seed request can straddle it. These short,
paced checks do not measure sustained throughput, independent host
loss, continuous router availability or a distribution of outage times.


## Single-node chart reopen

Render locally with Helm 3.18.6. The historical chart run used
`ab12817eebfc974be35f11c8ba838007eb79bf6c` and rendered for Kubernetes
1.32.0. For a new run render the revision you intend to verify and record
both the chart and service revisions. Put the generated YAML on the lab
share alongside the runner. The repository keeps the runner and values.

```sh
bundle=$(mktemp -d)
cp test/k3s/chart/smoke.sh test/k3s/chart/values.yaml "$bundle/"
helm template guest deploy/helm/forge-cache --namespace default \
  --kube-version 1.32.0 -f "$bundle/values.yaml" > "$bundle/initial.yaml"
helm template guest deploy/helm/forge-cache --namespace default \
  --kube-version 1.32.0 -f "$bundle/values.yaml" \
  --set storage.requireExistingStore=true > "$bundle/reopen.yaml"
```

Use the single-node lab fixture with boot markers `forgeid=1 nodes=1`.
Place the rendered bundle on the guest's read-only share at
`/host/chart`. From inside that disposable guest only, run:

```sh
sh /host/chart/smoke.sh --disposable-lab
```

The [guarded chart runner](../test/k3s/chart/smoke.sh) requires one
Ready lab node, the local-path provisioner, and a default namespace free
of existing workload objects and claims. It seeds and verifies 32
deterministic 128 KiB blobs via pod loopback. It then rolls out the
require-existing-store template. For a shell-based init container, the
read-only claim mount must contain readable regular segment and index
files and a nonempty index. The runner checks the successful init,
changed pod identity, stable PVC and PV identities and binding, and
all 32 exact blobs after reopen. Each `guest-load` command must exit
successfully and produce one complete, unambiguous receipt. The runner
validates the before and after snapshots with `guest-k3s chart-reopen`
before printing success. The check includes the strict serving
environment and exact init command, even when the init status is
successful. Each rollout has a 120-second deadline. All kubectl calls
use bounded captures. The runner refuses stdout at 512 KiB and
forwards up to 4 KiB of stderr per call. Failure diagnostics leave the
lab resources in place.

The chart requests 256 MiB of ReadWriteOnce local-path storage and
sets a 64 MiB Forge byte budget and 2 GiB container memory limit.
A local-path storage request does not enforce a filesystem quota.
The earlier chart smoke used the shell runner before the checked-in
guard. That historical strict chart run used the guarded runner before it
logged the two witnesses.
Its saved initial render omits `FORGE_REQUIRE_EXISTING_STORE` and its
reopen render sets it to `1`. The console records successful initial
and replacement rollouts, a successful runner exit, and verification
of 4,194,304 bytes in two RPCs after replacement. The runner also gated
success on a changed pod UID, matching PVC and PV identities, and a
successful required-store init. The console omitted those identities
and the init exit code, so it cannot support an independent offline
verdict. The run did not exercise rejection of a missing store.

The current runner records both object sets in the private guest
console. It captures the first after the initial verification and
before applying the reopen render, then captures the second after the
replacement rollout and final verification. Each capture uses the
previously validated PV name, a 15-second API deadline with a
five-second termination grace period, and a 128 KiB evidence limit.
The runner rechecks the Pod and binding after each capture.

The offline verifier compares the same StatefulSet controller and
reciprocal Bound PVC/PV binding across different pod UIDs. It requires
both pods to be live and Ready, and checks the replacement's strict
reopen setting and successful init on the retained mount. It pins the
chart's store-check and serving commands and their arguments. Both
snapshots must report the same local PV source and node affinity.
The cache and strict-reopen init must mount the volume root.

Keep the complete console private. The `chart-before ` and
`chart-after ` witness lines follow their respective verification
reports. The verdict requires both inline witnesses. Separately supplied
snapshots have no binding to that console, and older captures without
witness lines cannot produce a chart verdict.

```sh
guest-k3s verdict chart < "$evidence/chart-with-witnesses.log"
guest-k3s chart-reopen "$evidence/chart-before.json" "$evidence/chart-after.json"
guest-k3s load verify 9092 0 32 < "$evidence/chart-verify.json"
```

The last two commands check the raw JSON snapshots and a raw workload
receipt separately. Both are silent on success. Use the console verdict
to check the full ordered lifecycle. The `load MODE PORT FIRST COUNT`
command accepts only `seed` or `verify` receipts. It also rejects
duplicate keys, inconsistent byte and RPC totals, and incomplete input.

The offline verifier refuses a missing PV object, a PVC that points
to a different PV, and a changed PV identity even if the replacement
is Bound to the same PVC. It also refuses a missing or unchanged pod
UID. The synthetic console fixtures exercise both the complete capture
and those refusal paths. On a live guest, a missing PV object and an
empty provisioned PV are different faults. For an empty-volume drill,
start the strict render as the first workload in a separate fresh
guest and capture the Bound claim, the required-store init's nonzero
exit and missing-file diagnostic, and failure to reach Ready within the
rollout deadline. A deadline alone cannot distinguish missing files
from scheduling or provisioning failure.

An initialized PV from another release can satisfy the strict file
and format checks. The reopen drill must compare the recorded Kubernetes
binding and verify the original bytes before claiming recovery. The
saved strict chart run measured positive reopen only. Live missing-PV
and wrong-PV behavior remain unmeasured. An unchanged PV source path
and a successful byte comparison establish the recorded Kubernetes
binding and logical contents. These witnesses carry no filesystem or
block-device identity, so a backing-volume substitution at the same
path with identical contents would also pass. The distributed console
records claim and volume identities but omits PV source paths.

## Four-guest recovery

Use the existing four-guest fixture with all four nodes Ready.
Keep [owners.yaml](../test/k3s/owners.yaml),
[router.yaml](../test/k3s/router.yaml), and the
[distributed runner](../test/k3s/smoke.sh) together on the private share.
The manifests pin the router and each of the three owners to distinct
lab guest nodes and use host networking for the private guest links.
They request independent local-path claims and a 64 MiB Forge byte
budget per pod. The router uses two mirror acknowledgements. The
control guest requires boot markers `forgeid=1 nodes=4`. Run only
inside that disposable control guest:

```sh
sh /host/distributed/smoke.sh
```

The runner uses the Rust `guest-k3s` verifier to check node readiness,
pod placement, the writable claim mount and reciprocal Bound PVC/PV
identity. It polls health and debt with per-call deadlines and fixed
attempt limits. The workload verifies exact bytes through router
loopback. To independently check saved JSON on a local machine,
use the same verifier. Keep raw evidence private.

```sh
guest-k3s nodes < "$evidence/nodes.json"
guest-k3s placement < "$evidence/pods.json"
guest-k3s health one_unavailable 1 < "$evidence/degraded-health.json"
guest-k3s debt 1 16 < "$evidence/restarted-debt.json"
guest-k3s debt 1 0 < "$evidence/recovered-debt.json"
guest-k3s verdict distributed < "$evidence/distributed.log"
```

The `distributed` verdict requires the returning-owner audit. After
the final routed read and zero-debt sample, the audit runner stops
owner 3 and starts an isolated strict-reopen service on its retained
claim. It reads all 48 deterministic blobs directly on that audit
pod's loopback port 9092. The runner checks the binding before and
after the read, removes the audit pod, restores owner 3 from the same
claim and checks full health before reporting success.

The verifier requires the four audit records in stop, mount, workload
and restore order. The stopped identity must match the rejoined
owner. The audit and restored pods must have fresh, distinct UIDs and
the same claim, PVC UID, PV name and PV UID. The direct workload
report must cover indexes 0 through 47, totaling 6,291,456 bytes in
three RPCs. The JSON verdict reports `evidence: "direct-owner"` and
the direct verification totals separately from the routed totals.
Audit pod removal and post-restore health are checked by the runner
before it emits the restoration record.

Older captures without that audit are replayable explicitly:

```sh
guest-k3s verdict distributed-routed < "$evidence/legacy-distributed.log"
```

The earlier four-guest run predates the direct audit.
It verified 32 seed blobs, continued reading with one owner down, and
acknowledged 16 degraded writes. Before and after router replacement,
the router reported 16 queued entries (2,097,152 logical bytes) on
the retained claim. After the owner returned on its retained claim,
the router reported full health and an empty queue at generation 1.
The final routed read verified 48 blobs
(6,291,456 bytes) in three RPCs. The offline verdict checks the ordered
scale and replacement records, compares the logged PVC and PV
identities and pod UIDs for both replacements, and checks the exact
workload and health reports and terminal zero VM exit. The runner
bounded the deletion wait and required the old pod to disappear before
scaling back up. The console does not include the pod-absence API
responses or the final identity checks for the two untouched owners.
That legacy verdict reports `evidence: "routed"`. It establishes
repair debt totals and routed availability. It has no direct sample
of the rejoined owner's contents. Neither verdict identifies the
individual debt entries before and after router restart or measures
repair convergence time.

Each verdict consumes at most 1 MiB per input and writes a single JSON
summary on success. Missing or out-of-order evidence and a missing or
nonzero VM exit cause a nonzero exit. The summaries omit raw
identifiers. Each verdict rejects lifecycle records from the other
scenario and requires the seed reports as well as the read reports.
Both paths rely on authentic captures from one run and on `guest-load`
for byte-by-byte verification. The reports carry no run identifier,
so substituting an identical workload report from another run is
undetectable.

## Recorded candidate runs

After the first successful run, the chart runner began checking both
restart modes before creating resources. The four-guest runner also
began checking the exact mounted claim root around the direct audit.
Repeating both runs with these checks gave the same results below.
The saved runners, manifests, chart, service and validator sources match
`a4b5a762f9be718b0da7438039530f31d84e5f4a`. Both runs used the same
local OCI archive with SHA-256
`1b88ab6d74373401903871d0ba493d6feb3629dc122574c74fa19e9498edb5be`.
The guests ran ARM64 Linux 7.3.9-0-virt with K3s `v1.37.4+k3s1`.
Both control consoles recorded PASS. All five boots exited zero.
Replaying the captures through `guest-k3s verdict` passed independently.

| Fixture | Exact bytes verified | Retained-volume evidence |
| --- | --- | --- |
| One-guest chart rollout | 32 blobs, 4,194,304 bytes, two RPCs after replacement | Both inline snapshots show the same StatefulSet controller, reciprocal Bound PVC and PV identities, local volume source and node affinity. The Pod UID changed, and the replacement's read-only store-check init exited zero before strict serving. |
| Four-guest recovery | 48 routed blobs and 48 direct reads from the returning owner's retained volume, each totaling 6,291,456 bytes in three RPCs | Router and returning owner replacements matched their original PVC and PV bindings. The rejoined owner, audit Pod and restored owner had distinct Pod UIDs and the same recorded owner 3 binding. |

The four-guest run seeded 32 blobs before the outage and acknowledged
16 more with one owner unavailable. The router reported 16 repair
entries totaling 2,097,152 logical bytes on both sides of its
replacement. It reported zero entries at generation 1 after rejoin,
before the direct audit. The audit verified all 48 blobs over the
standalone service's pod loopback. The runner confirmed audit Pod
removal and full health after restoring the owner. See the [audit
protocol and earlier failed attempt](K3S_RECEIPTS.md).

The chart snapshots show a 256 MiB ReadWriteOnce local-path claim and a
PV with reclaim policy `Delete`. The observed retention covers Pod
replacement. Preserve the claim and its binding when repeating the
trial. Keep full captures private and use the commands in the
[single-node chart](#single-node-chart-reopen) and
[four-guest recovery](#four-guest-recovery) sections for reproduction.

## Scope

The runs exercise pod replacement, availability with one owner down,
and recovery on retained local volumes within one physical host.
They do not establish stock-image compatibility, node failover,
independent host failure domains, power-loss durability, sustained
resource bounds, cold-device reads, or physical device write costs. See the
[chart contract](../deploy/helm/forge-cache/README.md) and
[production gates](PRODUCTION.md).
