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
one fixed owner triple, standard 16 MiB objects and a 3 MiB batch limit.

## Provision once

The kit uses `~/.local/bin/{forge-service,etcd,etcdctl}` for trusted
executables, `~/.local/state/forge-team-cache` for state and
`~/.local/libexec/forge-team-cache` for the operator script. Use a
persistent filesystem for state and confirm the intended mount before
bootstrap and recovery. The state root itself must be absent for bootstrap.
The three owner directories and three voter directories are separate
beneath it. Keep the bootstrap file `quorum.conf` in the root.

From the checkout, copy the exact units and executable into the current
user's directories.

```sh
mkdir -p "$HOME/.config/systemd/user" "$HOME/.local/libexec" "$HOME/.local/state"
install -m 0755 deploy/team/forge-team-cache "$HOME/.local/libexec/forge-team-cache"
install -m 0644 deploy/team/forge-team-{backend.target,voter@.service,owner@.service,pool.service} \
  "$HOME/.config/systemd/user/"
systemd-analyze --user verify \
  "$HOME/.config/systemd/user/forge-team-backend.target" \
  "$HOME/.config/systemd/user/forge-team-pool.service"
systemctl --user daemon-reload

team_cache() {
  "$HOME/.local/libexec/forge-team-cache" \
    "$HOME/.local/state/forge-team-cache" "$HOME/.local/bin" "$@"
}

team_cache bootstrap
systemctl --user start forge-team-backend.target
team_cache enroll
systemctl --user start forge-team-pool.service
team_cache check
```

Use Bash for this command block. `bootstrap` prepares each owner identity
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

## Restart and recover

Use `systemctl --user restart forge-team-owner@2.service` or
`forge-team-voter@2.service` for a single role. Keep the store and port
together. Check status, debt and exact readback of known artifacts
after rejoin. Use `systemctl --user stop forge-team-backend.target`
for a coordinated stop including the pool. Restarting the whole pool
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
controller is available. The ceilings total 5,376 MiB. Start with an
8 GiB lab host and measure RSS and page cache under the intended load.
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
Systemd supervision, the pool and live capacity sampling require
verification with the integrated release. Independent machines, sustained
tail latency and refusals, physical I/O cost, and recovery under
device loss remain [production gates](PRODUCTION.md).
