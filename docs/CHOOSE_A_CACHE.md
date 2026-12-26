# Choose a cache

Start on an isolated Linux host with disposable data. The default service
listens on loopback. All of the current [release trials](ROADMAP.md)
share a physical failure domain.

## Which setup fits?

| You want to | Start here | Plan for |
| --- | --- | --- |
| See a real cache hit | Run [`./try-forge`](FIRST_BUILD.md#try-forge-cache). | A disposable six-action Bazel project. The trial cleans up after itself. |
| Speed up repeated local builds | Run [`./try-forge --new-cache DIR`](FIRST_BUILD.md#use-a-persistent-cache) from the checkout. | A foreground router, three owner processes, two write acknowledgements and repair. Choose an absent directory and preserve it between sessions. |
| Cache output files larger than 16 MiB | Run [`./try-forge --new-large-cache DIR SPOOL`](FIRST_BUILD.md#cache-a-project-with-large-file-outputs). | Files through 128 MiB, a separate scratch directory and three verified copies of every output to publish an action. |
| Try the shared catalog and grow it | Follow the [team setup](TEAM_CACHE.md#start-from-source) and run `./team-cache start`. | Three metadata voters, two workers, systemd user units and standard storage triples. Rehearse a live append before onboarding a workload. |
| Use a single storage process | Start a [single store](README.md#rust-service). | The cache becomes unavailable when that store goes offline. |

## How will I know it worked?

For a persistent launcher, wait for the gRPC address and the inventory
address on stdout. [Build the same target twice](FIRST_BUILD.md#cache-a-build-from-your-project)
with separate output bases. Upload results on the first build and disable
uploads on the second. Check the remote hit in the execution log and
compare the materialized files. A local incremental build can also be fast.

Open the [dashboard](CLUSTER_DASHBOARD.md) at the printed inventory address.
Look up a file by SHA-256 to see its shard and indexed copies. Inventory
shows metadata. [Scrubbing](SCRUB.md) checks stored bytes where supported.

The persistent local launchers enable 32 MiB of [router RAM](ROUTER_RAM.md)
with second-hit admission. Eligible files up to 4 MiB can be served from
verified resident bytes during an outage. A restart or eviction removes
that copy. Larger files rely on storage even when hot.

## What happens when an owner stops?

With a two-ack policy, eligible writes can use both survivors and leave a
durable repair obligation. [Review the large-file rules](LARGE_REPAIR.md)
before depending on new action hits during an outage. Losing a second
managed owner or the router can stop a local cluster. All profiles need
a surviving copy from a hit through the later file download.

In the large profile, [verification at the owner](LARGE_ROUTER.md#opt-in-to-action-dependency-verification)
can avoid moving file bytes during a hit check. A download still needs
those bytes. A failed read can try another owner before the response
starts. If the client loses an open response, it must retry. Publishing
a large action requires three verified copies even when a two-ack policy
allows degraded [blob uploads](LARGE_REPAIR.md).

For a [local cluster](LOCAL_CLUSTER.md#recover-from-a-managed-owner-exit),
check [repair status](REPAIR_STATUS.md). After an orderly stop, run
`./try-forge --resume-cache DIR` or `./try-forge --resume-large-cache DIR SPOOL`
with the original paths. Strict reopen checks the existing stores.

For a [team cache](TEAM_CACHE.md), use `./team-cache status` and
`./team-cache summary` to check health, pending repair and headroom.
The [catalog limits](QUORUM_CAPACITY.md) apply independently. Allow for
65,536 published blob receipts, 16,384 live actions and 64 MiB of encoded
action values. Two-ack mode also caps outstanding repair tickets at 4,096.
A full catalog can stop writes even with free space on the owners.
Plan [receipt retirement](QUORUM_TURNOVER.md) before the catalog fills.
Recovering disk space takes a separate owner maintenance step.
