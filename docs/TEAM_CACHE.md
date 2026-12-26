# Run the Forge team cache on one Linux host

Use this kit on a trusted, isolated Linux host. It serves one cache at
`grpc://127.0.0.1:19000`. Two worker processes share the listener of
`forge-service quorum-pool`. Three independent etcd processes hold the
catalog and three dedicated standard owners hold payloads. Every port,
including etcd client and peer ports, binds to IPv4 loopback. Processes
with access to that loopback interface can use the services. Run the
client workspace on the same host and network namespace.

Use a matching release of `forge-service` with `prepare-member`,
`quorum-capacity` and `quorum-pool`, plus etcd and etcdctl **3.7.5**.
Use a Linux systemd user manager, Bash 4.4 or later, GNU coreutils, and util-linux
`flock`. This guide starts services for the current user only. It uses
the [two-ack quorum profile](QUORUM.md#enroll-a-two-copy-catalog) with
one initial owner triple, one optional append, standard 16 MiB objects and
a 3 MiB batch limit.

## Provision once

The kit uses `~/.local/bin/{forge-service,etcd,etcdctl}` for trusted
executables, `~/.local/state/forge-team-cache` for state and
`~/.local/libexec/forge-team-cache` for the operator script. Use a
persistent filesystem for state and confirm the intended mount before
bootstrap and recovery. The state root itself must be absent for bootstrap.
The three owner directories and three voter directories are separate
beneath it. Keep the bootstrap file `quorum.conf` in the root.

Install the matching service and etcd tools at the paths above before
continuing. From the checkout, paste the block below in Bash. It runs
provisioning in a subshell that stops on the first failure. Keep this
shell open for the remaining operator commands.

```bash
team_cache() {
  "$HOME/.local/libexec/forge-team-cache" \
    "$HOME/.local/state/forge-team-cache" "$HOME/.local/bin" "$@"
}

(
set -euo pipefail
for tool in forge-service etcd etcdctl; do
  if ! test -x "$HOME/.local/bin/$tool"; then
    printf 'Missing executable %s\n' "$HOME/.local/bin/$tool" >&2
    exit 1
  fi
done
mkdir -p "$HOME/.config/systemd/user" "$HOME/.local/libexec" "$HOME/.local/state"
install -m 0755 deploy/team/forge-team-cache "$HOME/.local/libexec/forge-team-cache"
install -m 0644 deploy/team/forge-team-{backend.target,extra.target,voter@.service,owner@.service,pool.service} \
  "$HOME/.config/systemd/user/"
systemd-analyze --user verify \
  "$HOME/.config/systemd/user/forge-team-backend.target" \
  "$HOME/.config/systemd/user/forge-team-pool.service"
systemctl --user daemon-reload
team_cache bootstrap
systemctl --user start forge-team-backend.target
team_cache enroll
systemctl --user start forge-team-pool.service
team_cache check
)
```

`bootstrap` prepares each owner identity
offline, temporarily starts three new voters, checks their health and reaps
them before marking the layout complete. If bootstrap fails, preserve the
partial root and diagnose the process output. The kit refuses further
bootstrap on an existing root.

The backend target starts strict voter and owner units independently.
A voter requires its existing nonempty backend and WAL. An owner uses
`FORGE_REQUIRE_EXISTING_STORE=1`, so loss of its original file pair or
member ID stops startup. Owners expose pinned inventory and capacity
using `FORGE_PREFILL_SOURCE=1`. `enroll` waits for all three voters
to pass health checks through the cold election, then runs one
`quorum-init` with `FORGE_MIRROR_ACKS=2` to pin all six identities.
Wait for the owners to report readiness if the first enrollment
cannot reach them. Enrollment refuses to overwrite `quorum.conf`. If the result is ambiguous, preserve
the state. With no file present, retry only with the same voters, owners
and port order. With a file present, start the pool and run `check`.
An incomplete file calls for diagnosis using the
[quorum recovery contract](QUORUM.md#start-a-disposable-cluster).

| Role | Ports | Persistent directories |
| --- | --- | --- |
| etcd clients | 2379, 2381, 2383 | `voter-1`, `voter-2`, `voter-3` |
| etcd peers | 2380, 2382, 2384 | Same voter directories |
| CAS owners | 19101, 19102, 19103 | `owner-1`, `owner-2`, `owner-3` |
| Client endpoint | 19000 | Workers share the pinned `quorum.conf` |

`check` runs `quorum-status`, `quorum-health` and `quorum-capacity`
with the enrolled two-ack policy. For fresh enrollment, require
generation 1, active state, the expected ports, usable capacity samples
and zero repair tickets. After a successful status probe the kit keeps
both health and capacity reports, including partial reports from a
degraded cluster. Those probes can fail while a majority and two pinned
owners still serve some requests. Compare quota headroom and filesystem
space separately. An unavailable owner has unknown capacity.

The pool readiness line `127.0.0.1:19000` is emitted after both workers
are ready. View it for the current start with
`journalctl --user -u forge-team-pool.service -n 30`. Confirm the
application path with a real workspace. The `check` commands probe
metadata and owners directly. They do not send a request through the pool.

To start the pool with the user manager after subsequent logins, optionally
run `systemctl --user enable forge-team-pool.service`. The pool unit pulls
in its backend target. User-manager lifetime follows the host's existing
login and linger policy.

## Attach and verify a workspace

Follow the [team acceptance rehearsal](TEAM_ACCEPTANCE.md) for verified Bazel
hits, an owner outage, repair, a six-owner append and strict restart.

Choose a local Bazel target that produces regular file outputs. Run
the same target from two fresh output bases to distinguish a remote
hit from a locally reused result.

```sh
target=//path/to:target  # replace with a target in the current workspace
bases=$(mktemp -d)
bazel --output_base="$bases/first" build "$target" \
  --remote_cache=grpc://127.0.0.1:19000 --remote_upload_local_results=true
bazel --output_base="$bases/second" build "$target" \
  --remote_cache=grpc://127.0.0.1:19000 --remote_accept_cached=true \
  --remote_upload_local_results=false --remote_download_outputs=all
```

Check for a remote cache hit for the chosen action and compare the
resulting output bytes. Builds with local fallback may still succeed
during a cache outage. Save the hit counts and diagnostics. Keep the
`--remote_cache` flag in a workspace-specific Bazel configuration once
the check passes. This kit keeps directory-action publication disabled.

## Add three owners without stopping the pool

This kit permits one explicit append. The new members use
`owner-4` through `owner-6` on ports **19104–19106**. The existing
client endpoint, three voters, original owner ports and `quorum.conf`
stay in place. Confirm capacity for the additional stores, their
processes and stranded copies before provisioning.

1. With the original pool and owners running, run `team_cache check`.
   Require active generation 1, the original triple, healthy pins and
   zero repair debt. Resolve existing repairs before preparing.
2. Run the following commands from the same operator shell. Verify the
   three added owner units print their expected listener addresses for
   the current start. This step enables the extra target for subsequent
   backend starts. The default backend target on an unexpanded kit has
   no dependency on the extra target.

   ```sh
   team_cache prepare-extra
   systemctl --user enable --now forge-team-extra.target
   ```

   Provisioning claims the extra triple once before writing any store.
   The added units require a completed provision and use strict reopen.
   If provisioning is interrupted, leave the pool serving the original
   group and preserve the extra claim and partial stores for diagnosis.
   Do not start or prepare an incomplete triple.
3. Run the exact prepare, observe its revision, and then run one
   grow worker. Use a clean environment for catalog commands.

   ```sh
   team_quorum() {
     local verb=$1
     shift
     env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
       "$HOME/.local/bin/forge-service" "$verb" \
       "$HOME/.local/state/forge-team-cache/quorum.conf" "$@"
   }
   team_quorum quorum-prepare 1 1 19104,19105,19106
   team_quorum quorum-status
   # Continue after confirming generation 1, copying, weight 1 and the exact destination.
   team_quorum quorum-grow 1 1 19104,19105,19106
   team_quorum quorum-status
   team_cache check
   ```

   Forge pins all six owners and checks for zero debt atomically at
   prepare. Writes can be refused during the transition because the
   enrolled two-ack policy requires all copies during a prepared
   append. The listener and workers stay up. Keep ordinary builds
   running if appropriate and retain any retries or failures in the
   workload evidence.
4. Require active generation 2, both ordered triples, no prepared
   destination and six healthy pinned owners. Verify exact outputs
   from a known pre-append target and a fresh build through port 19000.
   Use the [direct copy audit](QUORUM_GROWTH.md#prepare-and-grow) if
   validating physical replica placement. After a later planned
   restart, keep the extra target enabled and reopen all committed
   volumes using the original bootstrap file. Repeat status, health
   and application checks.

If prepare or grow is interrupted or a response is lost, read
`quorum-status` before taking further action. If generation 2 is
active, audit the successor. For the exact pending destination, follow
the [quorum recovery procedure](QUORUM_GROWTH.md#recover-an-interrupted-append)
to retry, take over after the old worker has stopped, or abort using
the current revision. If the predecessor remains active after an abort,
restore all required pins and drain any new debt before choosing a
fresh prepare. Keep both triples. A retry can reverify copies from
an interrupted attempt. Never re-enroll the catalog or initialize a
missing committed owner.

## Restart and recover

Use `systemctl --user restart forge-team-owner@2.service` or
`forge-team-voter@2.service` for a single role. Keep the store and port
together. Check status, debt and exact readback of known artifacts
after rejoin. Use `systemctl --user stop forge-team-backend.target`
for a coordinated stop including the pool. The pool has 40 seconds to
stop and reap its two workers before systemd can force-kill the unit.
Each owner has 35 seconds to stop, allowing its 30-second gRPC drain.
Restarting the whole pool
unit closes its listener until the new pool binds. Within one running
pool, the other worker keeps the inherited socket when its sibling
restarts. A connection on the exiting worker can still break.
Clients must reconnect. For an ambiguous mutation, check routed CAS
visibility and bytes or read the current authoritative action before
deciding whether to retry. The pool does not replay mutations.

On a full cold start, let the original voters form a majority and the
original owners reopen. Startup refusals can consume the systemd
restart budget. After correcting the volume, executable or port issue,
use `systemctl --user reset-failed UNIT` then start that unit again.
Lost quorum can block reads of published data as well as writes.
One owner outage can allow new writes with two durable replies plus a
quorum repair ticket. A second loss, invalid pin, full store or
exhausted repair ledger can refuse writes. Preserve the original
state after a refusal. Never bootstrap replacement volumes into this
layout. See [quorum repair and limits](QUORUM.md#publication-and-limits).

## Budget and qualify

The units cap the pool and its two workers together at 1,536 MiB, each
owner at 512 MiB and each voter at 768 MiB where the user memory
controller is available. The ceilings total 5,376 MiB with three owners and 6,912 MiB with six.
Start with an 8 GiB lab host for the initial profile and allow at least
10 GiB for the expanded profile. Measure RSS and page cache under the
intended load.
The pool's **32 MiB per worker** second-hit RAM cache accounts for
resident payload only. Transport, metadata, allocator overhead and
file cache need separate headroom. An aggregate cgroup OOM can interrupt
the whole endpoint.

Each owner has a 1 GiB byte quota, 65,536 object slots and 262,144 part
slots. etcd has a 256 MiB backend quota, periodic one-hour compaction
and retention of five WAL and snapshot files per voter. These limits
leave index overhead, filesystem metadata, journal output, retained
history and space used during recovery. Monitor volume free space and
etcd alarms. Catalog receipt and action limits can refuse writes before
owners reach their byte quotas. Plan capacity using both tiers.

Run `bash deploy/team/test-kit.sh` on Linux for offline command and
refusal checks with local stubs. It does not start systemd or open any
sockets. The user-unit syntax check above and the workspace exercise
qualify different parts of the setup.

A disposable ARM64 Linux guest ran bootstrap and the role commands as
an unprivileged user with etcd 3.7.5. After enrollment and after individual
and full backend reopens, the pinned health report showed generation 1,
two acknowledgements, three healthy owners and zero repair tickets.
This run used a 768 MiB ext4 image and a control service binary with
SHA-256 `18fafd55a1217396267a25044e1f43fc74fb488cce8a1f9259f158778564b1ad`.
It ran the role executables directly under a disposable harness.
A fresh repeat also prepared and activated the equal-weight second
triple with the original single control router still running. Generation
2 reported both ordered triples, six healthy pins and zero debt after
reopening the control router and the added owners. The bootstrap file
hash stayed the same. The catalog was empty during the append, so this
run transferred no artifacts. Systemd supervision, the pool and live
capacity sampling require verification with the integrated release. Independent machines, sustained
tail latency and refusals, physical I/O cost, and recovery under
device loss remain [production gates](PRODUCTION.md).
