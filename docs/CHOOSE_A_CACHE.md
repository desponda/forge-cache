# Choose a cache

Start on an isolated Linux host with disposable data. The default service
listens on loopback. All of the current [release trials](ROADMAP.md)
share a physical failure domain.

## Which setup fits?

| You want to | Start here | Plan for |
| --- | --- | --- |
| See a real cache hit | Run [`./try-forge`](FIRST_BUILD.md#try-kiln). | A disposable six-action Bazel project. The trial cleans up after itself. |
| Speed up repeated local builds | Run [`./try-forge --new-cache DIR`](FIRST_BUILD.md#use-a-persistent-cache) from the checkout. | A foreground router, three owner processes, two write acknowledgements and repair. Choose an absent directory and preserve it between sessions. |
| Cache large files locally | Run [`./try-forge --new-large-cache DIR SPOOL`](FIRST_BUILD.md#cache-a-project-with-large-file-outputs). | Files through 128 MiB, a local action authority and a separate scratch directory. |
| Share a standard cache | Run [`./team-cache start`](TEAM_CACHE.md#start-from-source). | Files through 16 MiB. The systemd user kit starts two workers, three etcd voters and three storage owners. |
| Share large files | Start a fresh [large team](TEAM_CACHE.md#install-the-large-profile) with `FORGE_TEAM_PROFILE=large ./team-cache start`. | Files through 128 MiB. Use dedicated large owners and worker scratch. Both team profiles can append a second storage triple. |
| Store large, rebuildable outputs once | Use [one-copy large edges](DISPOSABLE_LARGE.md). | Files through 128 MiB. Each edge needs private scratch. Loss of the only copy can interrupt a download. |
| Trade extra copies for occasional rebuilds | Try a [disposable cache](DISPOSABLE_CACHE.md). | One local action authority and 1, 2, 4 or 8 storage processes. Each digest has one owner. A disk loss can force a rebuild or interrupt a download. |
| Use a single storage process | Start a [single store](README.md#rust-service). | The cache becomes unavailable when that store goes offline. |

## How many copies will I pay for?

A storage **triple** is three owners assigned to the same group of digests.
Each distinct cached blob goes to one group. A thousand actions that refer
to the same object can share its three copies. A second triple divides the
work across groups. It does not turn three copies into six. Two write
acknowledgements let the client finish early when a member is down. Repair
still owes the third copy.

For 10 TiB of distinct blob data, budget for about 30 TiB of logical
payload across a healthy replicated layout, or 10 TiB in the disposable
layout. Deduplication inside an owner, indexes, temporary files, free space
and filesystem allocation change the device totals. The catalog has its
own cost. Neither estimate predicts IOPS or build time.

## Do I need etcd?

A single server and both persistent local launchers work without etcd.
Choose the [team setup](TEAM_CACHE.md) when multiple routers need to
publish results and agree on which builds can reuse them.

Suppose a router finishes an upload while a copy worker activates a new
storage group. The router uses the file digest and the current placement
rules to find its group. If the rules changed, it must verify the new
copies before publishing the upload. The shared catalog records those
rules, upload receipts, build results and pending repairs. The file bytes
stay on the storage nodes.

| One process stops | What happens in the team setup |
| --- | --- |
| A router worker | The other worker accepts new connections at the same address. Clients on the failed connection must reconnect. |
| An etcd process | Two of the three can still agree on the catalog. A leader election can briefly interrupt requests. |
| A storage process | A verified copy can still serve the file. Outside an expansion, eligible uploads can finish on two copies and record the third for repair. |

Two of three etcd processes form a **quorum**. With fewer than two,
requests that need the catalog can fail even if all the files are on disk.
Bazel can see an error instead of a cache miss. The
[storage policy](#what-happens-when-an-owner-stops) independently controls
how many copies an upload needs. All processes in this kit share one host.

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

In steady operation, the two-copy policy lets eligible writes use both
survivors and record the missing copy for repair. While a team expansion
is pending, writes need all three current copies. Files that move also
need all three destination copies. A stopped process can block those writes
until recovery or cancellation of the expansion. [Review the large-file rules](LARGE_REPAIR.md)
before depending on new action hits during an outage. Losing a second
managed owner or the router can stop a local cluster. All profiles need
a surviving copy from a hit through the later file download.

In the local large-file setup, [verification at the owner](LARGE_ROUTER.md#opt-in-to-action-dependency-verification)
can avoid moving file bytes during a hit check. The shared large-file
setup streams the dependencies to verify them. A download still needs
the file bytes. A failed read can try another owner before the response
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
