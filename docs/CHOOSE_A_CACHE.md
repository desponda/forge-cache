# Choose a cache

Start on an isolated Linux host with disposable data. The default service
listens on loopback. All of the current [release trials](ROADMAP.md)
share a physical failure domain.

## Which setup fits?

**Local** keeps the cache on a single Linux machine. Follow
[the first build](FIRST_BUILD.md#use-a-persistent-cache) to keep a cache
between sessions. The launcher manages one router and three owner
processes. A [standalone server](README.md#rust-service) or its
[Helm chart](../deploy/helm/forge-cache/README.md) uses one process
and one volume. Losing that process makes the endpoint unavailable.

**Cluster** separates client traffic from the disks holding build outputs.
[Try losing a disk](TRY_ROLLING.md) with two running frontends first.
For rebuildable files, [one-copy storage](DISPOSABLE_CACHE.md#independent-action-shards)
spreads the payloads and action records across separate stores.
Choose [rolling roots](OWNER_ROTATION.md) when setting up the frontends
to enable live CAS replacement. For replicated files, the
[team kit](TEAM_CACHE.md#start-from-source) provides one address,
two workers and a shared catalog on a single host. It has separate
[backup and restore](TEAM_RESTORE.md) and [upgrade](TEAM_UPGRADE.md) procedures.

### File size and growth

The standard limit is 16 MiB per file and 3 MiB per batch. For files
through 128 MiB, provision dedicated owners and private scratch
from the start. Large files and their small companions can share the
same endpoint. Choose the [local launcher](FIRST_BUILD.md#cache-a-project-with-large-file-outputs),
[a one-copy cluster](DISPOSABLE_LARGE.md) or the
[installed team kit](TEAM_CACHE.md#install-the-large-profile).
The large team kit has no supported backup or restore workflow.

For one-copy storage, enroll [rolling roots](OWNER_ROTATION.md) at setup
to add capacity repeatedly or replace a failed disk. Both file sizes
still use one writer per digest. Above eight CAS slots (limit 1,024), a miss
can check at most two stores. Growth can then make old copies unreachable.
[Check the upgrade boundary](OWNER_ROTATION.md#add-capacity)
before a second addition or crossing eight. Existing [ordinary roots](DISPOSABLE_GROWTH.md)
and [fixed fleets](DISPOSABLE_FLEET.md) allow only one addition and
cannot switch to rolling roots in place.
The team kit can grow once, from three to six owners, for
[standard](TEAM_CACHE.md#add-three-owners-without-stopping-the-pool)
or [large](TEAM_CACHE.md#append-a-large-owner-triple) files.
Check [catalog headroom](QUORUM_CAPACITY.md) separately with
`./team-cache summary`. Changing layouts requires fresh state.
[Check a rollback](CACHE_MIGRATION.md) before switching clients.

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

A single server, both persistent local launchers and the one-copy cluster
work without etcd. The one-copy edges agree on a layout and use a
separate action store for each action shard.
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

On a one-copy cluster, an unavailable CAS slot can force a local rebuild.
An affected upload can fail while it is down. A previous hit cannot
protect the later download if the only copy disappears.

On a replicated team cache, the two-ack policy lets eligible writes use both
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
