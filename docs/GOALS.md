# Goals and acceptance criteria

Deliver a production-grade Linux CAS for Bazel and native builds, horizontally scalable to petabytes. [Production requirements](PRODUCTION.md) govern every milestone. Keep builds correct under pressure. A popular artifact should stay in place when read.

## Current status and next work

[Trusted local first use](DISPOSABLE_CYCLE.md#trusted-local-first-use-with-a-separate-control-record)
uses a durable single-incarnation record. Remote enrollment remains separate.

[Pod-bound cycle owner startup](DISPOSABLE_CYCLE.md#bind-a-disposable-volume-to-a-pod-uid)
covers local disposable media identity and restart. The [disposable Deployment target](decisions/0006-frontend-storage.md#disposable-deployment-target)
is one scale request from eight to nineteen owners using local-disk-backed
emptyDir. It still requires trusted enrollment, live route proof and
a stable client Service. The current Helm chart remains single replica.

Use the [release candidate roadmap](ROADMAP.md) for the order of work,
the supported profile and the next acceptance check. The results below
record what individual configurations have demonstrated.

The [owner address check](VERIFICATION.md#owner-address-resolution)
covers the shared serving and stopped-owner resolver for loopback and
fixed guest links. Independent hosts still require endpoint bindings for
owners and voters, transport authentication and a physical loss trial.

Make [local and cluster](../README.md#choose-a-deployment) the two ways
to start. Keep the same client address as a cluster grows. The
[rolling trial](TRY_ROLLING.md) checks a rebuild on disk loss and reuse
after a replacement. It adds storage twice and checks outputs written
between additions after a full restart. [Mixed-size turnover](VERIFICATION.md#mixed-size-one-copy-turnover)
passed replacement, one addition and cold reopen in one ARM64 Linux
guest. Qualify the cycle append companion by losing the leader’s successful
prepare reply before saving its receipt, with the follower still at the
predecessor. Also exercise interrupted follower prepare, partial activation
and a follower restart after a foreground write. The default loopback
fixture also checks a Pod-bound appended owner through strict rejoin,
changed-UID and blank-store refusal, and dependency reproof. Qualify
the Kubernetes controller and stable Service separately.
Next qualify the fenced outcome after physical ENOSPC and run the mixed
workload on independent hosts. Compare reads per miss, spool use
and cost per successful build as disks fill.

The [fenced replacement companion](OWNER_ROTATION.md#replace-one-fenced-owner-from-one-admin-host)
records and resumes one fixed-width replacement from a trusted Linux
admin host. Qualify lost prepare and activation replies with real owners,
exact surviving bytes and action misses, then confirm cold rejoin through
the original roots. Kubernetes fencing and replacement remain separate.

The [desired roster command](OWNER_ROTATION.md#reconcile-to-a-desired-roster)
plans one bounded append from a complete, trusted CAS roster. Qualify
direct growth from eight to nineteen owners under load and repeated journal
recovery before integrating an orchestrator. Keep the control roots
durable and admit each newly provisioned owner by its pinned identity.
The [convergence companion](OWNER_ROTATION.md#converge-in-one-invocation)
can drive the same append chain from one durable operation directory. Its
[progress query](OWNER_ROTATION.md#inspect-convergence-progress) reports
verified enrollment separately from desired width while recovery is pending. The
[lookup forecast](OWNER_ROTATION.md#forecast-lookup-eligibility) compares
legal append widths before an operator changes the roster.
Run the [isolated Linux process fixture](VERIFICATION.md#desired-roster-convergence)
to check foreground traffic through split activation and cold pinned
readback and the trusted enrollment tick before assigning a production qualification gate. Kubernetes scale
events, Pod incarnation admission and ephemeral loss recovery still
need separate qualification.

In one ARM64 Linux guest, the [standard three-ack pool](VERIFICATION.md#standard-three-ack-pool)
served verified hits and refused new writes with one owner down through
a worker restart. Retries after strict reopen reached all three original
stores. Permanent loss of a strict owner remains open. Repeat on independent
hosts under build traffic and include failed builds, retries and unpublished
owner bytes in the cost per successful build.

[Wide rolling growth](decisions/0053-wide-rolling-cas.md) bounds reads to
two eligible homes above eight slots. The 1,024-slot placement model needs
separate qualification for open connections, resource pressure and hit loss
on multiple hosts.

[One-copy CAS turnover](VERIFICATION.md#one-copy-cas-turnover) has a
two-object Bazel trial for verifying exact outputs after eviction and
reopen. The [rolling fixtures](VERIFICATION.md#rolling-one-copy-cas-turnover)
check typed replacements, two live additions under pressure and the first
wide transition on the original listener addresses. The
[combined pressure fixture](VERIFICATION.md#rolling-cas-and-action-turnover-together)
checks 64 replacements and strict reopen with independent action quotas.
Next measure admissions, misses and rebuild time on a representative
working set with independent volumes.

The [one-copy trial](VERIFICATION.md#one-copy-outage) lets a local
cache spend one payload copy per digest. In an isolated Linux guest an
unavailable owner forced one of two actions to run locally. The second
remained a remote hit, including with uploads enabled. Both hit again
after the original store returned. A [stopped owner change](DISPOSABLE_CACHE.md#replace-a-lost-owner)
keeps the other shards and the action index. In a four-owner Bazel
trial the first combined build with an empty replacement reused one
action and rebuilt one. Both actions hit after cold reopen.

The [optional download window](VERIFICATION.md#download-after-a-hit)
keeps small verified outputs in one frontend for five seconds from
publication. The [large edge option](DISPOSABLE_LARGE.md#keep-a-large-output-for-immediate-download)
can also hold one verified large output in its bounded scratch. Measure
reservation misses, edge scratch I/O and their effect on completed builds. A late read or change of frontend can still lose the output.

[Fresh owner verification](VERIFICATION.md#one-copy-action-lookup-traffic)
reduced loopback traffic on 32 action lookups from about 5.57 MB to
58.8 kB in two Linux guests. Check end-to-end builds with output
downloads, real network latency and competing verification work.

In a [four-boot Bazel trial](BAZEL_BUILD_COST.md#four-fresh-boots-with-version-2),
each cold plus edited build pair averaged 2,173.5 guest device writes
and 1,979 busy ms with one copy versus 6,901 and 5,353 with three.
The profiles have different failure behavior and routing. Repeat with
concurrent builds, loss and turnover, counting queue latency,
recomputation and unsuccessful builds.

A one-copy router or edge can [retain repeated CAS reads in RAM](ROUTER_RAM.md#disposable-one-copy-router-and-edge).
In a local [owner outage test](VERIFICATION.md#one-copy-ram-reads) the
warm edge served resident bytes. The cold edge missed. Action hits still
required direct evidence. In a [rolling 1 MiB hot-set replay](DISPOSABLE_RAM.md#rolling-edge),
all 61,440 timed RAM-on calls verified with zero owner reads. With RAM
off and 16 clients, the edge refused one of 24,576 calls with bounded
waiting and 20,318 with immediate admission. Successful batch p99 rose
from 6.26 to 10.68 ms. Qualify mixed traffic, eviction and independent
hardware before estimating production savings.

[Independent action shards](VERIFICATION.md#one-copy-action-shards)
separate public edges from fixed one-copy metadata and payload stores.
After a cold restart in [six guests](../test/guest/disposable/README.md),
both edges returned four hits each. With one action guest stopped each
returned two hits and two misses. All four payloads survived. Measure
the extra metadata hop, skew and recomputation on separate hosts before
recommending this layout for shared use.

[Public read bursts](READ_PRESSURE.md) on one-copy routers refused
one call in 61,440 with bounded waiting. The immediate baseline
refused 40,530. Successful batch p99 at 16 clients rose from 5.54 to
10.36 ms. Verify mixed build deadlines with slow owners and larger
working sets before tuning the queue for sustained load.

[Action turnover](VERIFICATION.md#action-turnover-under-pressure) kept
two edges serving a two-record shard after a third publication and cold
reopen. A frequently read record survived 128 further admissions and
eight reopens in a storage test. Measure the rebuild cost of cold
ordering after restart. The [combined pressure fixture](VERIFICATION.md#rolling-cas-and-action-turnover-together)
checks independent CAS and record evictions across a live append and cold
reopen. Measure device writes and recomputation with both limits enabled.

[Rolling clusters](OWNER_ROTATION.md#add-capacity) can add CAS slots
repeatedly, up to eight. [Two frontends](VERIFICATION.md#successive-online-additions)
preserved reads across additions, replacement and cold reopen. A separate
run reached every width through eight and rejected a ninth owner.
Measure historical lookup costs and skewed misses on independent hosts.

[Live growth on ordinary roots](DISPOSABLE_GROWTH.md) adds CAS slots
once. Two local edges expanded from one to three owners without
rebinding their listeners. A [Bazel trial](VERIFICATION.md#grow-live-disposable-edges)
added a second owner with zero uploads on warm reads. An edit put two
files on that new owner. [Independent groups of edges](DISPOSABLE_FLEET.md)
can coordinate using a fixed roster and one report per group. Measure
skew, the extra probes on old data, and recovery after losing a control
disk on separate hardware. Both placements must remain provisioned.

[Rolling replacement](OWNER_ROTATION.md) keeps the edges running after
a permanent CAS loss. A local Bazel build with uploads enabled reused
one action and reran one during a hard stop. After one refill the other
edge hit twice. In two [seven-guest trials](VERIFICATION.md#replace-a-live-one-copy-slot)
both edges hit the surviving two actions and missed only the other two.
A fresh store received the missing objects. Verify the same behavior
with independent physical hosts, simultaneous builds and no spare disk.
Measure the rebuild cost and effect of an outage after a reported hit.

[Large one-copy outputs](VERIFICATION.md#one-copy-large-outputs) support
files through 128 MiB. A Linux transfer test covered the maximum.
Losing one owner forced the affected action to run locally while the
other still hit. [Live expansion on ordinary roots](VERIFICATION.md#expand-while-serving-large-outputs)
adds CAS capacity once. Two Bazel trials served existing outputs through
activation and cold reopen, then placed a new file above 16 MiB on the
added store. They used one Linux host and a fixed set of action shards.
Measure scratch I/O and the cost of full-file proofs under mixed builds.
Qualify owner loss between a hit and its download before wider use.
The [mixed-size rolling tests](VERIFICATION.md#replace-and-expand-a-large-rolling-fleet)
verified a 128 MiB file and its sidecar through replacement, one addition
and cold reopen. A separate test preserved downloads at two, three and
four owners. Next measure lookup time and scratch use when the only copy
is on the oldest eligible disk.

[Disk-backed batch trials](BATCH_ADMISSION.md) finished with all
1,024 objects accounted for in eight short runs on one guest. Earlier
limits refused requests. [Grouping queued writes](BATCH_ADMISSION.md#grouping-queued-singleton-writes)
reduced guest write counts in both orders of an additional eight-run
comparison. Recovery took longer. Repeat on separate devices, including
single-client traffic, mixed request sizes and a stalled owner.

[Protected shared-large withdrawal](LARGE_RECEIPT_PRESSURE.md) returned
one catalog slot after a real 60-second wait. Four voter-backed fixtures
also exercised action and publication fences, rebuild exclusion and
cancellation. At most 16 receipts can retire per minute before scan time.
The [stopped-owner sweep](LARGE_VOLUME_REUSE.md) also refilled an
interior gap on a dedicated v5 large owner without extending its segment.
A public 8 KiB buffered refill also reused the full owner's interior
after withdrawal. An interrupted mixed write preserved the live data.
The next gates are faster withdrawal, persistent
storage interruption tests and sustained service during maintenance.

A [Bazel build during owner loss](VERIFICATION.md#publish-a-build-result-during-an-owner-outage)
published a new 16 MiB output and action with the large file opt-in.
The installed strict pool served the hit, the recovered owner served it
alone and a cold restart preserved it. Keep the default strict. Measure
failed publications and repair pressure across independent hosts before
recommending this option for shared builds.

In the [twelve-guest live-loss trial](../test/guest/quorum-growth/vm/dual/large/README.md#hold-a-router-connection-across-live-owner-loss),
one client retrieved both files from an action hit after a storage VM
was forcibly stopped. The HTTP/2 connection stayed open and both routers
served subsequent reads. Repeat under sustained traffic and measure
retry costs on independent hardware.

In a [separate live repair run](VERIFICATION.md#rejoin-during-an-upload-and-repair-trial),
both router sessions completed held downloads through an owner stop.
They returned the same action before, during and after the outage.
The team accepted a new file on two owners, tracked one repair, then
restored the third copy on the original disk. In the [Bazel variant](VERIFICATION.md#bazel-during-live-repair),
a fresh client fetched the exact output with its uploads disabled
before the owner could restart. Exercise prolonged loss
with continued writes and verify recovery under disk pressure.

[Packed scratch replay](PACKED_UPLOADS.md) reduced owner read calls from
14,880 to 8,343 in four write-only pairs. All eight trials recorded 250
device writes. Measure the combined read view and packed replay under
sustained mixed traffic before extrapolating to build costs.

[Committed reads during large uploads](READ_CONTENTION.md) served
3,196 of 3,200 scheduled reads during fresh appends in four Linux trials.
The previous owner served 3,177. No write was lost. Four late arrivals
still failed the schedule, and device write counts remained comparable.
Measure across routers and longer mixed traffic before sizing a cluster.

[Exact large repeats](REPEAT_UPLOAD_COST.md) avoided a temporary file
while rechecking client and resident data. Five paired Linux trials with
writeback forced during a repeat cut median device writes from 87 to 2.
Median device counts were unchanged for ordinary short runs. Count device
operations per successful build before changing capacity assumptions.

The [two-router pressure trial](VERIFICATION.md#concurrent-batch-publication)
accepted all 512 writes in eight one-owner outages and verified all
affected objects on the returned volume after every repair. The
16-client healthy trial also completed both waves. Short one-client
runs slowed down. Repeat against independent disks with a growing
catalog and real build traffic before sizing a deployment.

[Nearby reads](VERIFICATION.md#nearby-owner-reads) exercised standard
and large shared catalogs with a preferred pin, its loss and fallback.
Test independent zones under skew and count transferred bytes alongside
tail latency before recommending an operator policy.

[Repeated file-only action lookups](VERIFICATION.md#receipt-queries-for-repeated-actions)
needed two voter transactions after a three-transaction cold hit in the
tested configurations. Every hit still verified the owner. Measure real
voter CPU, queueing and bytes under churn and many concurrent routers.

The [paired large action replay](../native/service/examples/verify-load/SHARED_LARGE.md#measured-on-one-linux-host)
on a shared catalog verified the same 16 MiB + 1 B file at an owner on
every hit. The median combined lookup and download time fell by 18.8%
across four single-client runs. Measure different layouts, concurrent
writers and real device traffic before projecting throughput.

The [small dependency trial](VERIFICATION.md#small-action-dependency-verification)
verified 22 distinct files with three owner calls per action hit. The
control used 22 calls. On one Linux guest the medians fell from
2.25–2.30 ms to 1.05–1.18 ms. Both paths verified all 90,112 bytes.
Measure competing CAS traffic before adopting that latency for planning.

The [large-file launcher](FIRST_BUILD.md#cache-a-project-with-large-file-outputs)
served a Bazel action with a 128 MiB file and a 31-byte companion after
clean restart on one host. [Verify both outputs](VERIFICATION.md#persistent-large-files)
on fresh output bases. This profile still uses a single action authority.
In a [paired trial](VERIFY_LOAD.md#large-action-lookup), checking files at
their owners reduced owner-to-router traffic for three lookups from
403 MB to about 263 bytes. Three direct lookups took 437 ms instead of
851 ms at the median. The 21-second upload in an early trial came from
the counting relay. A direct upload with three acknowledgements took
about 1.2 seconds on tmpfs. Next measure device reads during concurrent
lookups, downloads and repair on separate hosts.

The [large team cache](LARGE_TEAM.md) passed ARM64 Linux
loopback drills with real voters. A [six-owner RPC test](../native/service/tests/quorum_large.rs)
verified one 128 MiB file and a 97-byte companion across independent
routers and after strict reopen. The [owner loss](../native/service/tests/quorum_large_loss.rs)
and [interrupted replay](../native/service/tests/quorum_large_replay.rs)
drills checked durable repair debt and an explicit refusal followed by
a verified retry through the second router. Pool restart, unsupported
maintenance refusal and degraded owner reports passed separately.
A [Bazel trial](VERIFICATION.md#shared-fixed-roster-large-catalog) on one
Linux VM verified four hits for a 128 MiB output and a 31-byte companion,
including a read with one owner stopped and hits through both routers
after strict reopen. The voters stayed up.
[Online expansion](QUORUM_GROWTH.md#large-quorum-append) now adds a
three-node group to this profile. The [focused trials](VERIFICATION.md#live-shared-large-growth-and-refusal-gates)
cover writes during transfer, explicit abort and retry, and unchanged
metadata after a refusal. A [twelve-guest trial](VERIFICATION.md#expand-a-large-team-across-guest-disks)
on one machine verified 12 assigned copies after expansion and again
after a complete cold restart. [Large owner recovery](QUORUM_REPLACE.md#exercise-original-and-appended-slots)
also covers replacement of an original or appended slot. The Linux
loopback tests interrupted a rebuild, resumed it under a new claim and
rejected the original disk after replacing its identity. One process died
after an action hit. Both delayed downloads completed with that volume
offline and the catalog stayed unchanged through those reads.
[Five-device measurements](BAZEL_DEVICE_IO.md#three-trials-with-a-lost-owner)
found 35.75–36.00 owner operations per successful build including
between-build work. Three 12-build runs each had nine remote hits.
Separate the client and voter disks, measure peak queueing and test
whether grouping small rebuild copies reduces owner syncs.

The [five-disk Bazel trial](../test/guest/disposable-owner/README.md)
published an edit while one filesystem was absent and a second edit during
a live rebuild. The blank replacement served all three results alone.
Two of those hits also passed after a full restart with both survivors
stopped again. Repeat on separate hosts under sustained traffic and
measure bytes moved, failures and time to restore redundancy.

[Concurrent repair trials](VERIFICATION.md#recover-a-large-owner-volume)
also cover a rebuild arriving while both large upload slots are busy.
A separate
[guest disk replacement](../test/guest/quorum-growth/vm/dual/large/README.md#replace-a-missing-disk-after-cold-restart)
verified nine surviving copies before enrollment and all twelve after
rebuild. The outage began with the original guest shut down. Next run the
[replaceable disk trial](decisions/0030-replaceable-data-volumes.md)
under sustained traffic on independent hosts. The [installed repair, append and replacement drills](VERIFICATION.md#installed-large-team)
passed with real Bazel and a systemd user manager. Only the replacement
was available for one remote hit. Another hit followed a full team restart.
A separate guest
refused a missing mount and a mismatched volume marker. The installed
kit keeps voters and owners together. Keep it on persistent storage
while qualifying replaceable data disks with separate voters.

The [bounded large-owner rebuild copy path](REBUILD_WRITES.md) groups
verified small survivor copies within fixed item and byte limits. Its
device-cost effect remains unmeasured.

The [partial workspace canary](../test/team-workspace/MIGRATION.md)
served four of 13 actions from a newly seeded cache and all 13 after
routing back to the source. Repeat with active writers and independent
storage hosts before recommending a rollout.

For a migration, compare [remote reuse on the same measured actions](../test/team-workspace/PAIRED.md)
alongside [spend per successful build](CACHE_COST.md#read-paired-hit-coverage-alongside-cost).
Keep log coverage, interrupted attempts and verified downloads visible.
The local workspace replay covers one edit. Broader cost claims need
matched production traces and measured spend.

The [Rust workspace trial](FIRST_BUILD.md#build-three-rust-tools) keeps
one owner down for four builds and directly checks the repaired copies.
The separate [deferred download test](VERIFICATION.md#deferred-bazel-downloads)
exercises a failure after Bazel has accepted a hit. Next repeat both on
independent hosts and measure interrupted transfers, retry delays and
any unexpected local execution.

The [persistent first build](FIRST_BUILD.md#cache-a-build-from-your-project)
uses `forge-service explain` to compare cold, warm and strict-reopen Bazel logs.
The [diagnosis tests](VERIFICATION.md#offline-bazel-execution-log-diagnosis)
verify cache outcome counts and changed inputs. A [digest-selected report](CACHE_DIAGNOSIS.md#explain-a-known-output-digest)
matches one output across two execution logs and omits paths and labels.
It records the observed changes without inferring why a remote lookup missed.
The [team service trial](VERIFICATION.md#shared-endpoint-and-storage-recovery)
also exercised that workflow on a persistent catalog. A worker restart,
simultaneous voter and owner outage, four repairs, expansion to six owners
and a cold restart passed on one Linux host. A separate
[installed service rehearsal](VERIFICATION.md#installed-service-and-cold-reboot)
preserved six verified hits across growth and a guest reboot. The
[pooled ten-guest run](../test/guest/quorum-growth/vm/POOL.md) kept all
six repair tickets through worker replacement, drained them with one
voter still offline and reopened 27 copies on the same ten disks. Every
guest ran on one physical host. A separate
[twelve-guest rehearsal](../test/guest/quorum-growth/vm/dual/README.md)
forced one router guest off during a download. The client retried the
read once through the other router. Ten objects, ten actions and 30
assigned copies survived a cold reopen on the same host.
[Successive worker failures](VERIFICATION.md#successive-worker-failures-at-the-readiness-boundary)
also exercised a replacement already serving before the supervisor read
its readiness announcement.

[Quorum capacity](QUORUM_CAPACITY.md) reported the incomplete owner sample
during that outage. The [rebuild procedure](QUORUM_REPLACE.md) handles
one permanently lost volume in an active two-copy catalog. The
[interruption check](VERIFICATION.md#recover-a-lost-team-volume) requires
a fresh coverage scan after worker death. The [upgrade rehearsal](TEAM_UPGRADE.md)
distinguishes an executable rollback on the original placement from
recovery after an identity change. A [stopped copy](TEAM_RESTORE.md)
preserves all voter and owner trees at one cut. The [hot read test](ROUTER_RAM.md#shared-listener-pool-acceptance)
observed zero extra payload RPCs on the owners during two warm samples.
[Checking files at the owners](VERIFY_LOAD.md#shared-catalog) reduced
router traffic in a serial shared-cache trial. Check tail latency under
concurrent load before considering a default change.
Next combine pressure, live storage loss and a cold restore on separate
disks. Sustained metadata growth remains a separate qualification gate.

[Quorum inventory](QUORUM_INVENTORY.md) adds a bounded catalog cut for
receipt and action audits. At the 64 MiB action limit,
[standard action retirement](QUORUM_ACTION_RETIRE.md) let a second router
publish the refused result. The original receipt and three copies stayed
intact. [After an append](QUORUM_RECLAIM.md), verified historical
copies can be removed one owner at a time. A capped standard owner
[reused an interior gap](VERIFICATION.md#recover-space-after-team-growth)
for a missing replica without extending the segment.
The [protected withdrawal trial](VERIFICATION.md#delayed-downloads-during-retirement)
kept a previously returned output downloadable 50 seconds into a
manual retirement. A restarted worker had to wait the full minute.
Measure lookup overhead under contention and exercise delayed response
delivery, automatic eviction and more than 16 receipts at a time before
promising clients a retention interval.

[Receipt retirement](QUORUM_TURNOVER.md) recovered two slots at
65,536 live receipts. A [second trial](VERIFICATION.md#retirement-at-both-catalog-limits)
kept unrelated reads and uploads moving while withdrawing an orphan
at 16,384 actions. These caps remain. [Plan a batch](QUORUM_TURNOVER.md#plan-a-batch)
to distinguish protected rows from repair obligations before retiring
anything. The [repeat and refill checks](VERIFICATION.md#receipt-pressure-and-owner-reuse)
cover three small cycles and an owner at a fixed segment length.
The [small-action trial](VERIFICATION.md#bounded-action-scan) reduced
historical page requests from 2,048 to 256 for a balanced 16,384-action
catalog. Next measure sustained foreground latency and repair backlog as
the working set changes, including catalogs above 4 MiB. Full scans and manually stopping each owner for a
physical sweep still limit routine reclamation.

[Directory outputs](DIRECTORY_OUTPUTS.md) extend file action reuse to a
bounded set of nested outputs. Keep publication opt-in through the reader
upgrade. Verify repair and restart with the complete file and directory
closure before enabling it on a shared build cache.

[Live scrub](SCRUB.md) can retry a contended owner inventory during repair.
Measure refusals and latency at higher writer pressure and keep transport
failures distinct from missing copies.

The [fresh ByteStream repeat](FRESH_UPLOADS.md#repeat-after-queue-corrections)
verified 76,800 uploads after strict reopen. At four and eight clients,
median paired throughput rose 91.2% and 88.1%, with 13.3% fewer guest
write bytes. A serial client still wrote about 607 MiB for 400 MiB of
payload. Next isolate singleton metadata cost and measure foreground reads,
mixed uploads and owner eviction. Keep the [queued upload checks](VERIFICATION.md#queued-fresh-bytestream-uploads)
on every path that shares a commit. Power loss and independent hosts
remain unverified.

Twelve [paired RAM comparisons](ROUTER_RAM.md#measurements) across three
guest runs used two routing edges over six owners. At four clients,
128 KiB reads rose from
701 to 2,136 MiB/s. All 92,160 calls with warm RAM verified their bytes.
At 16 clients the uncached edge refused 57,319 calls. Measure cold-path
admission, mixed traffic, larger working sets and process RSS before
changing defaults.

In six [Linux ARM64 owner trials](ARM_OWNER.md), runtime CPU selection
raised four-lane throughput from 5,475 to 9,431 warm reads/s and from
2,021 to 5,672 duplicate uploads/s. Both builds verified each other's
stored bytes and action results. The workload fits in page cache. Next
measure a larger working set.

In six [staged group-sync pairs](STREAMED_OWNER_COST.md#staged-transaction-group-sync),
one final payload sync per append cut median paired unique-write time
31.35% at 16 MiB + 37 bytes and 36.67% at 128 MiB. The 128 MiB range read
slowed in five pairs, by up to 13.53%. These serial trials used one physical
host. Next isolate the range slowdown and measure writer hold time, foreground
p99, and writeback on nearly full persistent volumes with concurrent readers.
Power-loss recovery remains open.

The [owner health command](QUORUM_HEALTH.md) covers active and pending
placements. Use the [endpoint failover drill](QUORUM_DRILL.md) to distinguish
success between requests from retry after an interrupted download. Next
measure service continuity and refusal rates through real load balancing
on independent physical hosts.

The [shared catalog](QUORUM.md) supports independent routers during
[online expansion](QUORUM_GROWTH.md). The seven-guest run recovered 24
records after reboot and agreed on eight conflicting updates. A separate
ten-guest run replaced a stopped copy worker while serving writes, then
checked all 256 objects and actions after a cold boot. Both used one
physical machine. A [combined outage trial](../test/guest/quorum-growth/vm/OUTAGE.md)
after an append recorded six missing copies while one owner and one voter
were offline. All six tickets survived both router restarts. The owner
returned first, all 27 copies verified with two voters, and a cold reboot
preserved the nine objects and actions.

In two [interrupted append trials](QUORUM_DRILL.md#pending-destination-loss-and-retry),
a moving batch or stream upload restored the original route when a
pending owner stopped. Each run verified 21 original copies after
reopening the original stores and 21 destination copies after a live
retry. Each used one guest on one host.

In two [cold reboot trials](QUORUM_GROWTH.md#pending-destination-and-voter-loss),
one pending destination owner and one catalog voter were down together
when the first BatchUpdateBlobs or ByteStream write triggered the abort.
Both trials used ten persistent guests on one physical host. After the
append retry and an orderly cold boot, each verified seven objects on all
21 assigned copies and the seed action through both reopened routers.
The v2 audit bound each trial to its ten original image files and
matched 40 distinct boot IDs across both trials.
Next repeat the outage across independent hosts under sustained writes
and measure foreground refusals and p99 latency through recovery.

In three [paired growth trials](../test/guest/quorum-growth/vm/TRAFFIC.md#measured-transfer-cost)
the copy worker used owner-local verification. Median control network traffic
fell 42.6% with empty targets and 99.5% with existing copies. All 5,760
postflight copies verified on one physical host. Next measure owner CPU,
device reads and foreground tails under concurrent load and test
independent host loss during an append.

A [two-router repair fixture](decisions/0021-repair-retry-order.md)
tracked downloads across three sweeps per router of one 64 KiB ticket.
Retrying the unavailable owner first capped healthy reads at two payloads
for a middle-slot outage and four for a last-slot outage, down from six
and twelve. The returning owner received one upload and had to pass
readback before retirement. [Router metrics](QUORUM.md#loopback-router-metrics)
report completed repairs, failures and deferrals. Next measure duplicate
traffic and foreground latency across multiple pages while a backlog
drains on persistent volumes.

The final [Rust workload drivers](TOOLING.md#migration-inventory) cover
allocation, restart, growth, rolling recovery, repair, reconciliation, scrub,
frontend bursts and admission. The integrated Linux run completed all 12
commands. A [response ownership fix](TRANSPORT_PRESSURE.md#terminal-response-ownership)
also passed three complete eight-lane matrices after two earlier trials ended
with a refusal. Next test the same operating point under slow readers and
sustained disk pressure. Preserve all failed attempts in the comparison.

[Live capacity expansion](LIVE_GROWTH.md) keeps a strict authority serving through two consecutive weighted appends on loopback. The [Linux tests](VERIFICATION.md#live-capacity-expansion) also cover interrupted copying, late writes and reopening the latest generation. Two-copy mode now covers rollback on destination loss, generation-fenced retirement and new-group repair across a router restart. [Live edges](EDGE.md#live-edges) follow appends without a stopped cutover. Measure read throughput and metadata contention while the authority handles writes and temporary fallback. Exercise concurrent cold edges, offline replacement, full-volume errors and independent host loss.

The [large-object cluster](LARGE_CLUSTER.md#append-a-triple-while-serving)
can append one weighted triple while a local three-ack authority serves
ByteStream objects up to 128 MiB. The [manual Linux drills](VERIFICATION.md#large-cluster-live-append)
check exact destination copies, a sealed foreground upload behind the
inventory scan and strict reopen with the ordered committed list.
Nine separate drills passed on a disposable Linux ext4 guest at
`8d35ad94`, including a 128 MiB transfer, a moving nested Tree output,
loss of a destination after acknowledgement and a quota refusal followed
by a retry. The guest used a single host.
An [opt-in two-ack authority](LARGE_REPAIR.md) also supports live
append with an empty repair ledger. The [Linux recovery drills](VERIFICATION.md#large-two-ack-recovery-and-live-append)
passed on a disposable ext4 guest at `75c01dcf` with the growth-fence
unit tests enabled. They exercised a 128 MiB repair, a failed append
followed by a retry on the same authority, refusal with debt and a
post-append owner outage. These runs share one physical host.
Next quantify foreground tail latency and refusals when repair, migration
and clients contend for scratch on nearly full persistent volumes. Measure
[traffic and storage costs](LARGE_REPAIR_COST.md) during loss and rejoin.

A [seven-guest persistent-volume trial](GUEST_EXPANSION.md) added one triple during foreground reads and writes, reopened the committed layout and directly verified 2,832 copies across six owners. A fresh router read all 336 moved keys while the original three storage services stayed offline. All seven guests shared one physical host. Next qualify repeated appends and simultaneous failure during sustained foreground traffic on persistent volumes.

The [wide expansion replay](GROWTH_TRIALS.md#wide-three-pair-replay) verified 2,624 objects per run after adding three owners. The paired median time to publish fell 15.1% while the foreground write phase took 3.7% longer. Reduce write contention without weakening acknowledgement or restart guarantees. Measure larger inventories and two-ack operation on independent hosts.

The [Bazel growth replay](BAZEL_GROWTH.md) now checks reuse after a live
append and after losing one of the new owners. The
[64-action fixture](../native/service/examples/bazel-evidence/COST.md)
checks materialized outputs on a clean restart. Reduce cold publication
cost without losing acknowledged outputs on process loss. Next measure
concurrent builds throughout migration on independent hosts.

The [Bazel smoke checks](VERIFICATION.md#bazel-smoke) use a portable Rust HTTP fixture and the native Linux gRPC service. Keep the [historical SQLite results](BOUNDED.md) tied to their original revision. [Rust operator fixtures](VERIFICATION.md#operator-checks) cover configuration, health, maintenance fences, inventory pins, filesystem reserve and SIGTERM. The [transport pressure](TRANSPORT_PRESSURE.md) and [telemetry](TELEMETRY_TESTS.md) targets now cover zero-window saturation, exact-byte recovery, mirror accounting and RAM coalescing in Rust. The [reclaim and repair process tests](VERIFICATION.md#reclaim-and-repair-contracts) cover cursor compatibility, partial commits, queue diagnostics and strict restart in Rust.

The historical [reference HTTP replay](BOUNDED.md) restores a compiled object and links it after recovery. Rust drivers cover the retention model, churn, pressure, writer waits, mirror reads, [prefill](PREFILL_IMPACT.md), [reclaim costs](RECLAIM_COST.md), [durable admission](VERIFICATION.md#durable-admissions-over-grpc), [frontend bursts](VERIFICATION.md#frontend-read-bursts) and the [native lifecycle workloads](VERIFICATION.md#workload-suite). Native verification runs without a Node setup step. Keep benchmark comparisons on the same driver revision and reproduce historical JavaScript results in the checkout named by the guide.

Linux CI runs the [outage matrix](MATRIX.md), [partial-write recovery](CLUSTER_PRESSURE.md), [retention](VERIFICATION.md#owner-retention), [scrub](SCRUB.md), [reconciliation](RECONCILE.md) and [stalled-owner](VERIFICATION.md#stalled-owner) contracts in Rust. Keep the small deterministic fault fixtures alongside real multi-host qualification. The [cluster lifecycle tests](../native/service/tests/cluster_contract/README.md) check strict and degraded writes, copy recovery, identity and closed reports. Eight-lane [admission trials](VERIFICATION.md#concurrent-singleton-uploads) reached the RPC capacity limit even with the same owner binary in both arms. Preserve the refusal evidence and identify which response lifetimes coincide with the failed admissions.

[Strict reopen](VOLUME_RECOVERY.md) now checks initialized native volumes at each serving process start. A [four-boot ext4 drill](VOLUME_RECOVERY.md#full-disk-drill) recovered 16 existing blobs and an action after a short append and admitted the original retry. Next force an index sync failure on persistent media and validate recovery after unclean volume loss with an independent acknowledgement ledger.

[Persistent guest recovery](GUEST_DISKS.md) restored 16 queued copies across a router reboot and an absent owner VM. All three reopened volumes returned all 64 blobs independently. A [longer outage](GUEST_OUTAGE.md#paired-slow-connection-replay) preserved 96 repairs and all 384 blobs on each owner. Later batches avoided the repeated slow connect. Next measure repeated loss during active writes, early rejoin cost, disk pressure and authority loss on separate physical machines.

The [guest scale sweep](GUEST_SCALE.md#read-results-and-bridge-drops) recorded 2,809 bridge drops in the original trial. The clean repeat achieved 27.7% of linear throughput growth at 12 owners by median paired repeated-pass efficiency. Next use the bounded client calibration to locate saturation, then run on independent hosts with explicit tail-latency and refusal budgets and synchronized I/O accounting.

[Mixed restart traffic](READWIDTH_RESTART.md) exposed starvation of batch updates under parallel reads. Bounded waiting restored all 128 calls in six local trials with higher read p99. Measure sustained contention, larger writes and default serial behavior before rollout.

[Owner-local automatic repair](REPAIR_COST.md) halved loopback bytes in two five-pair trials. Measure CPU and disk reads on persistent owners before enabling the option broadly.

[Large owner-local repair](LARGE_REPAIR_COST.md#measured-transfer) used
33.59 MB of router–owner traffic versus 67.18 MB for a single missing
16 MiB + 37 B object in two matched pairs. All copies verified after reopen.
Keep the setting opt-in. Measure foreground interference, time to clear a
backlog, CPU and physical I/O on separate devices before broader rollout.

[Foreground repair](REJOIN_PRESSURE.md) cleared all 96 obligations during two paced uploads in each of six local runs. Median paired foreground p99 increased by 4.6 ms. Measure sustained backlog and per-device bandwidth on persistent volumes. Three or more continuously occupied slots can still prevent progress.

[Repair isolation](REJOIN_ISOLATION.md) covers separately returning groups. In the [connected-stall replay](STALL_COST.md#replay-after-helper-admission-and-retirement-changes), the unrelated group showed a committed repair before release in all six development-candidate runs. Measure repair and foreground latency under sustained load on persistent storage. Establish independent-host recovery once membership fencing and remote routing support it.

[Retained refills](REFILL_COST.md) avoided repeated CDC and chunk hashing. Median paired time fell 12% for single and 13% for grouped successful replacements. [Mixed churn](RETENTION_COST.md) included higher batch p95, so verify tail costs on persistent storage before deployment.

[Indexed growth](GROWTH_INDEX_COST.md) reduced median paired stopped time by 10% cold and 22% prefilled on a 32,768-object fixture. [Two-pass live staging](GROWTH_RESUME.md) verified the checkpoint, foreground progress and exact replicas after a planned stop. Measure longer persistent-device runs before changing growth defaults.

[Shared replica preparation](REPLICA_LOAD.md) reduced median full stopped growth time by about 28% on ARM64 tmpfs. Measure persistent disks and foreground latency during live prefill before increasing transfer concurrency.

[Parallel batch reads](READWIDTH_LOAD.md) verified all local workload calls with the opt-in enabled. Measure p99 and peak memory under simultaneous uploads and owner restarts before changing defaults.

[Two-edge recovery](REJOIN_LOAD.md) exercised short owner restarts. The worker batches up to 16 verified completions. Next measure backlog growth under persistent write load, foreground latency and physical writes during sustained recovery.

[Paired presence](GROUP_LOAD.md) reduced refusals with eight clients but raised successful p99. Keep it opt-in. Measure mixed reads and writes with slow groups before changing admission defaults.

[Degraded local edges](EDGE.md#degraded-writes-during-owner-restarts) share the authoritative repair queue. Measure competing edges, queue saturation and recovery time during sustained writes. Removing the single action and repair authority still requires replicated metadata.

The [direct mapping upload trial](CHUNK_MAPPING.md#recorded-upload-receipts)
recorded 84,839–348,370 edit request gRPC record bytes on the mapping arm and
8,390,470–8,390,520 on the control across three distinct edit shapes. Both
arms uploaded the complete base first and verified four parent copies per
shape after strict reopen. Next qualify pinned clients and measure index
growth, verification CPU and foreground p99 on persistent storage under
mixed load and near quota. Keep mapping opt-in on dedicated direct owners.

[Owner-local verification](VERIFY_LOAD.md) targets action validation traffic. Before wider rollout measure concurrent actions on persistent volumes, small-object CPU cost, recovery during rolling upgrades and an authenticated multi-host design. The local identity header cannot establish trust across hosts.

[Streaming router checks](ROUTER_MEMORY.md) cut memory for cold slices and action validation. Full owner responses still cross the transport. Measure that cost and the small warm latency regression separately.

[Cold partial reads](COLD_RSS.md) release the large owner allocation and [repeated chunks](REPEAT_EXTENT.md) need fewer reads. Measure router retention during authenticated reads and action checks next.

[Local edges](EDGE.md) separate CAS routing from the action process. [Two-group load](EDGE_LOAD.md) improved with two edges and flattened with four. Measure independent host scaling and action-authority availability before generalizing.

[Stopped expansion](GROWTH_ACTIONS.md) reuses the full verification of each destination while the same target handles remain immutable. Measure real device traffic, client drain and restart. Only this offline workflow requires downtime to publish the larger placement.

[Parallel replica calls](WAVE_LOAD.md) improve single-client throughput on loopback. Keep them opt-in until concurrent tail latency, transport memory during stalls and recovery across multiple groups are measured. Shortening the stopped growth phase remains a priority.

[Placement experiments](AFFINITY.md) show that whole-object routing can separate related chunks across owners. The minimum-chunk policy saves payload in the edit trace but increases peak load. Preserve the current routing contract while evaluating catalog cost and bounded skew.

[Growth during restarts](decisions/0008-weighted-growth.md#defer-a-temporarily-unavailable-source) can stage a new group while a source is unavailable. That offline publication path still requires stopping writers. The separate [live protocol](decisions/0015-live-growth.md) uses a destination-first write barrier during the scan. Extending it to partial replica availability requires repair coordination.

[Verified range reads](decisions/0010-verified-ranges.md) reduce warm payload work while retaining independent owner and router checks. Measure cold and warm reads during replica rotation, concurrent pressure, retries and sustained churn on persistent volumes.

Rust fixtures exercise process loss, inventory deadlines, stalled replicas and the [direct-owner and frontend wire contracts](WIRE_CONTRACT.md#native-protocol-fixture-parity). The [Rust Bazel replay](VERIFICATION.md#parallel-bazel-action-reuse) passed all five scenarios with real Bazel on a single ARM64 Linux guest. The [tooling inventory](TOOLING.md) tracks the active verification commands and their dependencies.

[Shared fills](RAM_LOAD.md) reduced duplicate owner calls and [early fallback](READ_FALLBACK.md) reduced the wait on a stopped primary in local trials. Next measure sustained foreground contention and concurrent cancellations on persistent volumes.

[Overlapping restarts](STAGGER.md) preserved acknowledged data across four local groups. [Repair deferral](REPAIR_FAIRNESS.md) reduced cross-group delay. Next measure stalls and rejoin with sustained arrivals and [startup cost](RESTART_COST.md) on persistent storage.

[Offline batching](RECLAIM_BATCH.md) reduced audit work in two Linux pairs per profile. [Pinned inventory](ALLOCATION_LOAD.md) increased observed index allocation during churn. Next measure restart cost and cursor lifetime during sustained growth, including clean shutdown, abrupt process loss and one unavailable owner. Verify every acknowledged digest after repair with [live scrub](SCRUB.md).

The [outage matrix](MATRIX.md) now covers multiple simultaneous failures across groups. The [growth estimator](ESTIMATE.md) measures logical transfer from pinned inventories. Next measure growth and repair under simultaneous foreground load with physical device pressure.

SIGTERM initiates bounded gRPC draining. Next verify actual image startup and pod termination during persistent-volume recovery. The [operations guide](OPERATIONS.md) includes maintenance and rollback checks.

[Workload measurements](CLUSTER_LOAD.md) expose cold-scan pollution. Test [second-hit admission](RAM_ADMISSION.md) with larger working sets and persistent media. The [weighted Bazel growth replay](BAZEL_GROWTH.md) observes the two repaired CAS entries after the owner restarts. Full payload verification directly on the returning owner requires a separate check.

The [stall fixture](VERIFICATION.md#stalled-owner) exercises a connected but paused owner. Measure the initial five-second timeout and repair queue growth under sustained degraded traffic before shortening deadlines.

Qualify the [shared-large sealed upload cutoff](VERIFICATION.md#check-a-silent-owner-during-sealed-upload)
and exact pinned recovery. Measure foreground tail latency and repair
age under sustained traffic with one delayed owner.

[Live reconciliation](RECONCILE.md) covers inventory gaps left by failed uploads. Next measure repair cost and latency under sustained writes and slow owners.

The [optional RAM cache](FRONTEND_RAM.md) reduced owner calls from 11 to 2 for a repeated-read fixture. Measure RSS, pollution and first-byte latency for mixed traffic before considering a default change.

[Historical copy removal](RECLAIM.md) now checks the current triple before every removal. Next measure repeated source audits and the stopped interval on persistent storage before increasing the page budget.

Local operators can inspect [capacity](CAPACITY.md) and [mirror availability](HEALTH.md). Next exercise [volume recovery](OPERATIONS.md) with a persistent Linux volume and validate sustained pressure on real storage.

M0 verified Bazel HTTP and gRPC within the documented scope. M1 [bounded payload storage](https://github.com/desponda/forge-cache/pull/5) landed at `6bd83c4` with 30 tests, cold, warm and edited Bazel builds on HTTP and gRPC, and five benchmark trials per storage mode. M1.1 [repository layout](https://github.com/desponda/forge-cache/pull/6) landed at `7f4a3f8`. Follow the [verification guide](VERIFICATION.md) for current commands. These milestones describe the Node reference. The Rust service uses a different storage format and quota contract.

The [matched replica trial](REPLICA_COST.md) recorded 191 owner write
completions for one copy and 573 for three in both orders. Include loss
and rebuild cost in the next comparison. The four guests measured a
small CAS-only workload.

The [striped catalog](decisions/0036-striped-receipts.md) separates
receipt and action accounting for a new standard deployment. In
[12 matched pairs](STRIPED_PRESSURE.md), write waves were shorter
with eight counters, while average read waves took longer. Test
sustained contention and skew near capacity before recommending it.
Three-to-six owner growth, refund, restart and debt renewal are
covered by [local voter scenarios](VERIFICATION.md#striped-catalog-accounting).
Independent machines and larger catalogs remain open.

The [mixed upload trial](MIXED_UPLOADS.md) measures how often both upload
methods share an immediate commit, including the single-client control.
Repeat on independent storage hosts under turnover and check the effect
on whole builds, failure isolation and disk queueing.

## Engineering targets

These are objectives. Use the [production gates](PRODUCTION.md) to evaluate them.

- Zero incorrect successful reads, zero read-triggered payload writes and zero persistent recency updates on hits.
- Lower NVMe write amplification than competitive baselines, effective deduplication across build generations and competitive p95 and p99 latency under sustained churn.
- Explicit memory limits, deterministic recovery with measured duration and at least 80% linear scaling efficiency under fixed latency and error budgets.
- Explain each artifact and write category through inventory and telemetry. Make installation and operation reproducible from a clean environment.

## Active work

[Live mirror replacement](REPLACE_LIVE.md) keeps a local two-ack
authority online during a standard volume change. The [Linux drills](VERIFICATION.md#live-same-port-mirror-replacement)
cover concurrent uploads and actions, recovery after interruption, restore
after an earlier committed replacement and verification of repair debt.
Next exercise real builds across both replacement and live expansion.
Handle an abandoned candidate when the original volume is permanently lost.
Measure sustained progress under load and repeat on independent hosts.

In the [Linux foreground cluster](LOCAL_CLUSTER.md), the router kept
serving with two healthy copies while one managed volume was missing.
Restoring the original directory and files allowed a scheduled rejoin
and retirement of repair debt without restarting the router. The
[launcher checks](VERIFICATION.md#supervised-local-cluster) also cover
expansion from three to six owners and restart at the new generation
on one host. Measure client-visible downtime and repair lag under
sustained traffic before making availability claims.

The [static cluster](decisions/0007-sharded-mirrors.md) shards immutable blobs across local three-way mirrors and verifies cross-shard file outputs. The [six-owner fixture](VERIFICATION.md#sharded-mirrors) exercises partial commits, corruption and one-digest repair. The router now pins store identities and supports [offline mirror replacement](VERIFICATION.md#replacing-a-mirror). The [weighted growth fixture](VERIFICATION.md#weighted-growth) adds a third group offline, preserving historical copies. Next, measure migration time, space overhead and stalls with realistic object counts. The [live prefill test](VERIFICATION.md#live-prefill) exercises budgeted transfer and resume alongside foreground read requests. Measure the cost of stopped reconciliation against cold growth, including full target verification. Add safe space reclamation and test interruption during active writes. Verify stale routes and interrupted cutovers before allowing concurrent placement changes. Replicated metadata and bounded online recovery remain open. Measure foreground impact, hot-shard skew and repair cost with independent failures. The [rolling restart fixture](VERIFICATION.md#rolling-owner-restarts) now checks degraded commits, automatic repair after router restart and replica read distribution. Next measure sustained repair lag under concurrent writes, slow peers and backlog exhaustion. The action authority remains a single point of failure. Keep network exposure restricted to loopback.

The [Rust service](decisions/0004-rust-reapi.md) supports trusted, local Bazel builds over gRPC. [Offline maintenance](decisions/0005-offline-eviction.md) can preview shared ownership and action invalidations, evict selected blobs and reclaim space. At capacity the owner defaults to rejection and offers [experimental retention](decisions/0005-offline-eviction.md#opt-in-owner-retention). Keep the offline ownership audit out of the request path.

The [tail reuse tests](decisions/0005-offline-eviction.md#verification) cover paused responses and repeated replacement under a write lock. The [first retention replay](VERIFICATION.md#retention-replay-v1) compares two policies with offline eviction. The [writer wait experiment](VERIFICATION.md#writer-wait-v1) found poor reader progress during continuous replacement. The [paired lock trial](VERIFICATION.md#paired-lock-comparison-v2) recovered reader progress at a cost to continuous writers. The [service churn trial](VERIFICATION.md#service-churn-v1) observed reader progress with one sequential writer and shared chunks. The [four-writer trial](VERIFICATION.md#concurrent-retention-pressure-v1) recovered missing admissions at higher latency. Skipping a repeated failed append reduced that latency. In [mixed load v1](VERIFICATION.md#mixed-load-v1), serialized admission consumed 93% of the interval with four readers. The [first-wave regression](VERIFICATION.md#first-wave-admission) now forces four queued writers behind a reader on a full store. Test moving immutable input verification outside the writer lock, retaining full on-disk checks. Measure overhead on duplicates and tiny blobs, real sync latency and sustained reader progress before changing lock policy. In parallel, test hot-key bursts, improve inspection under write load and extend clean Bazel replays. A local prototype or successful smoke test leaves the corresponding production gate open.

### Storage and foreground traffic

| Capability | Current limit | Evidence to close |
| --- | --- | --- |
| Online reclamation | [Joining adjacent free blocks](VERIFICATION.md#joined-retention-v4) reduced bypasses from 18–21 to 6–8 per 86 requests while protecting direct actions. Compaction and action invalidation remain offline. | Vary request order, sharing and direct action fanout and measure writer stalls under repeated grouped placement. Fill the store repeatedly while serving reads. Verify exact owners, shared chunks and affected actions across cancellation, relocation, failed commits and restart. Bound reverse-index memory, owner visits, action fanout and bytes moved. Refuse unsafe work and recover after ambiguous commits. |
| Retention | [Volatile library policy](VERIFICATION.md#volatile-retention-v5) reproduced v4 within a fixed scan budget. The [owner fixture](VERIFICATION.md#owner-retention) covers both policies with batch and ByteStream callers. | The [shared retention replay](VERIFICATION.md#shared-retention-v2) covers four shared prefixes and unequal action fanout. Measure read overhead, writer stalls and peak memory at the tracking limit. Compare on real build traces and measure the cost of ownership maintenance. Report useful hits, invalidations and stranded space with zero payload refresh or persistent recency writes on reads. |
| Capacity | Partial quotas | Both roles [limit concurrent decodes and retained responses](VERIFICATION.md#rust-reapi-service). The frontend charges outstanding unary request bodies after early owner rejection. Both roles recover from eight stalled batch responses by closing the affected connection. Test mixed traffic on a shared connection during shutdown and owner stalls during outbound ByteStream reads. Measure sustained RSS across repeated cancellations. Include physical index, pinned revisions, abandoned tails, temporary bytes and memory. The server exits on an uncertain index commit. Extend [index](VERIFICATION.md#index-sync-failures) and [segment](VERIFICATION.md#segment-io-errors) fault tests to supervised recovery, power loss and real volume exhaustion. Measure restart time and reconcile admitted objects independently. |
| [Frontend and storage](decisions/0006-frontend-storage.md) | Combined or two local frontends tested with one owner | The [transport tests](VERIFICATION.md#rust-reapi-service) cover stalled reads and cancellation before request completion. Test cancellation after dispatch, exhausted connection slots and action output retention during eviction. Early owner responses can leave four upload bodies, four unary requests and eight Read requests outstanding. A stalled owner channel retires after 45 seconds of retained request capacity. Measure repeated reconnects, mixed calls interrupted during retirement and sustained memory use. Stalled ByteStream bodies have a separate deadline. Exercise authorization, transport failure, stale routes and independent frontend caches before enabling cross-pod access. |
| Frontend RAM | [Routers](ROUTER_RAM.md) share verified batch and stream payloads across owner groups. Overlapping ByteStream loads share verified bytes in one process. Optional frontend [singleton batch sharing](decisions/0006-frontend-storage.md#sharing-singleton-batch-reads) ends at dispatch | Investigate small-read tail latency and distinct-key CPU overhead. Measure sustained bursts and mixed traffic before enabling completed reads by default. Bound bytes, keys and waiters. Test leader cancellation, backend errors, pollution and independent frontends. Count origin requests, bytes, CPU and latency. Keep mutable action and presence checks authoritative. Recheck access after policy changes and define behavior on eviction. |

### Client compatibility

The [migration rehearsal](CACHE_MIGRATION.md) verified two Bazel actions
against two independent local stores, including a read from the previous
cache after warming the destination. A changed output failed the comparison.
Repeat with representative projects and qualify a separate cache server.

| Capability | Current limit | Evidence to close |
| --- | --- | --- |
| ByteStream | Buffered up to 16 MiB by default. The [dedicated owner](LARGE_OBJECTS.md) stages up to 128 MiB with two scratch slots and retry from zero. | Bound replicated staging and verified reads across owner restart. Measure memory, filesystem traffic and tail latency under concurrent transfers. |
| Directory results | [Opt-in Tree results](DIRECTORY_OUTPUTS.md) with full dependency checks. Bazel 7.6.1 rebuilt nested output and its consumer from a clean output base. | Repeat the two-shard build with shared metadata, independent owner failures and concurrent pressure. Root-only results and symlinks remain open. |
| Compression | Identity only | Negotiate Zstandard. Bound decompressed bytes, reject malformed streams and compare CPU to wire savings. |
| Instances | Default only | Issue identical keys in two namespaces. Prove tenant isolation through storage, admission and cached reads. |
| Digest selection | SHA-256 only | Select additional functions from client demand. Exercise explicit negotiation, ambiguous lengths and key separation. |
| Capability negotiation | REAPI subset. A dedicated direct owner advertises both streaming mapping flags at 2.13, with `UNKNOWN` chunking. | Qualify capability and retry behavior on pinned external clients. Verify fallback on default owners, frontends and routers. Require independent vectors before advertising a named chunking algorithm. |
| Wire chunk mapping | [Optional direct owner](CHUNK_MAPPING.md) with a 16 MiB parent limit. The [wire and fault fixtures](VERIFICATION.md#direct-owner-chunk-mapping) cover ordered recipes, bounded admission and strict reopen. | Measure CPU and index cost of verification, alias publication and arbitrary recipe assembly under concurrent reads and writes. Qualify stopped maintenance and recovery on the mapping format before wider rollout. |

Run separate clean output bases with disk caching disabled. Change a leaf input, a shared dependency and the toolchain independently. Check output groups, byte equality and execution logs. Distinguish local reuse, client bypass, remote misses and complete remote hits.

### Operations and isolation

| Capability | Current limit | Evidence to close |
| --- | --- | --- |
| Transport identity | Loopback only | Test TLS identities, expiry, rotation and rejected peers before exposing a listener beyond loopback. |
| Permissions | Trusted writers | Enforce separate CAS read, presence and write privileges and separate action read and write privileges. Deny untrusted action publication and test redaction. |
| Metrics | [BatchReadBlobs outcomes and ByteStream load sharing](decisions/0004-rust-reapi.md#local-read-metrics) | Reconcile per-method outcomes, bypasses, queue pressure, sync time, write categories and origin load under concurrency. Bound labels and measure collection overhead. |
| Tracing | No export | Correlate sampled requests across frontend, storage and maintenance. Test exporter failure, bounded queues and privacy. |
| Kubernetes | [One local replica with a CAS readiness check](../deploy/helm/forge-cache/README.md). The [isolated lifecycle lab](K3S_REOPEN.md) records strict chart reopen and four-guest repair on retained local-path claims. | [Foreground pod loss](K3S_REOPEN.md#foreground-traffic-and-repair) recovered six writes and verified 114 copies directly on the owners. Keep traffic active through authority replacement and test separate hosts, missing volumes, pressure, upgrade and rollback. Qualify the [disposable Deployment target](decisions/0006-frontend-storage.md#disposable-deployment-target) separately. Retained storage keeps the StatefulSet and exclusive persistent-volume design. |

The [cluster dashboard](CLUSTER_DASHBOARD.md) can now locate an exact CAS
digest on its assigned triple without scanning other shards. The [capacity command](CAPACITY.md#committed-local-cluster)
and dashboard identify the limiting owner by byte, object and part quota.
A missing answer suppresses group headroom. Test foreground latency during
concurrent inspection, expansion and repair on independent volumes.
Use the [first build](FIRST_BUILD.md) for a persistent project cache and a
read-only replay after restart. The [combined Bazel recovery trial](VERIFICATION.md#combined-bazel-recovery-trial)
checks hits, replica bytes and RAM fills on one Linux host.

The [optional dashboard](decisions/0004-rust-reapi.md#local-inventory) serves one expiring snapshot with indexed chunk bytes and interior gaps. A two-page fixture verifies stable totals during an upload. Measure startup scan time across catalog sizes. Measure foreground latency, index growth and failed page requests with inspection disabled, idle and active. Report unknown provenance explicitly.

### Distribution

| Capability | Current limit | Evidence to close |
| --- | --- | --- |
| Remote storage | Local files | Verify forwarded requests under slow backends, cancellation, retry limits and partial responses. Bound fan-out and in-flight data. |
| Weighted placement | One host | Measure skew, movement and latency on unequal nodes. Interrupt expansion and reject stale owners. |
| Replication | Three pinned copies in the guest lab | Enforce the [replicated profile](PRODUCTION.md#data-contract) across failure domains. Verify acknowledged reads after host loss and refuse unsafe admissions. |
| Repair | Durable queue for degraded writes and verified replay | Corrupt a replica, verify the source, throttle repair and restart mid-copy. Reconcile inventory and never discard the last healthy copy. |

### Baselines

- Compare [cost per successful build](CACHE_COST.md) across matching
  workload windows. Include retries and failed builds in spend. Measure
  device writes and cross-zone traffic separately. The worked example
  is synthetic. A matched trial on independent hosts remains open.

- [Reference benchmark v2](https://github.com/desponda/forge-cache/pull/8) admitted 5,905,935 mixed bytes per run. Process write calls accepted 17,355,128 bytes in whole mode and 18,158,120 with CDC before close. The [audit](https://github.com/desponda/forge-cache/pull/7#issuecomment-8015255344) found 95 action misses in 96 probes. These figures describe the Node reference.
- Retain the slow eight-lane trial in [concurrent uploads](VERIFICATION.md#concurrent-singleton-uploads). Extend [process-loss checks](VERIFICATION.md#native-process-loss) to explicit sync boundaries. Keep external comparisons private. Match workload, hardware, capacity and durability. NVMe host writes, sustained churn, horizontal scaling and production qualification remain open.

## M1 · Original acceptance criteria for bounded storage

Start from the integrated HTTP and gRPC cache on main. Keep the reference implementation in Node and SQLite for this milestone. Prove the contract before considering a Rust rewrite.

A reviewer should be able to replay a build that repeatedly reads a hot library while cold artifacts fill the cache, watch the inventory change, restart the cache and retrieve the expected bytes. Include a small deterministic demo using the same code paths as the server.

- Add an explicit, configurable budget for **unique live chunk payload bytes**. Keep the default documented. Reject a single object larger than the configured cap without losing existing entries. Report payload, metadata and measured disk footprint separately.
- Evict logical objects under pressure. Preserve shared chunks until their last reference disappears. Never return a stale action hit with unavailable outputs. A conservative action invalidation strategy is acceptable if documented and measured.
- Verify each committed mutation against an independent reference model. Cover repeated chunks, duplicate puts, AC replacement, empty objects, shared owners, failed commits, capacity boundaries and restart. Include a deterministic seed in failures.
- Cache hits cause zero application payload refresh writes and zero synchronous persistent recency updates. Prove this with instrumented write paths and an independent read-only check. Bound the memory used for popularity tracking.
- Show quota, live bytes, evictions and shared space in a revision-consistent inventory. An independent audit must reconcile manifests with stored chunks. Make unknown provenance visible.
- Compare CDC with whole-object storage on identical traces. Meet the evidence requirements in [Verification](VERIFICATION.md). Include at least one workload where CDC costs more than it saves. Report tradeoffs honestly.
- On Linux prove cold execution and warm remote reuse over both Bazel HTTP and gRPC with matching output bytes. Add a changed-input case that produces the new output. Rerun the existing test suite and CI.
- Supply a readable PR with reproduction instructions, an independent review and resolved critical findings. Report any missing evidence explicitly. Merge through the review gates in AGENTS.md and verify main. Releases are separate.

## Roadmap from M2 onward

M2 and the file-output portion of M3 are in progress. M4 has process-loss and short-write tests. M5 has a static single-host prototype. The remaining M4 and M5 gates and M6 through M8 are open.

| Phase | Question to answer | Exit evidence |
| --- | --- | --- |
| M2 · Storage engine | Does a Linux-native layout reduce write amplification under pressure? | Compare the reference, candidate and a pinned external cache on the same versioned trace, capacity and durability settings. Include allocator overhead, tail latency and host writes. |
| M3 · Interoperability | Which clients can use the cache unchanged? | Versioned REAPI capability matrix, real Bazel clients, ByteStream recovery, missing outputs and directory tests. |
| M4 · Crash recovery, bounds and access | Can shared users trust the service after faults? | Authentication, tenant isolation, bounded admission, corruption handling, crash tests and recovery runbooks. |
| M5 · Distributed CAS | Can storage grow without downtime? | Sharded metadata, verified placement, fault injection, inventory consistency, expansion and repair under load. |
| M6 · Qualification | Which deployment profiles meet the release gates? | Hardware-backed endurance, scale-out, soak, upgrade, rollback and operator evidence. Publish verified limits. |
| M7 · Native builds | Can an unmodified CMake project reuse safe compile results across clean checkouts? | Clang launcher, Ninja fixture, header and toolchain invalidation, local fallback on uncertain inputs. |
| M8 · Distributed execution | Can isolated workers recover without changing results? | Lease expiry, worker loss, reproducible outputs, locality experiment and traceable scheduling decisions. |

Choose subsequent work based on evidence. Do not claim production readiness or superiority to another cache from a synthetic microbenchmark.
