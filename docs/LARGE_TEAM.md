# Share large files across team builds

This opt-in profile is for a fresh, trusted Linux loopback lab: three
metadata voters, one or two dedicated owner triples, two acknowledgements,
and two routers. Roles on one host share its disk, power and host failure
domain. Use matching binaries. This profile has its own bootstrap and
large-owner volumes; never convert or reuse a standard catalog or owners.
The [large-object guide](LARGE_CLUSTER.md) defines the 128 MiB file,
192 MiB distinct action closure, 64 MiB combined log and Tree limits.
For action-row or encoded-action-byte pressure, use the separate
[shared-large action-pressure procedure](LARGE_ACTION_PRESSURE.md); coordinate
one operator at a time. It retires action rows only, never CAS receipts or
owner payloads, and has no measured performance result yet. Protected
retirement of eligible catalog receipt rows is separate. See
[large receipt pressure](LARGE_RECEIPT_PRESSURE.md); it does not delete owner
payloads, imply catalog physical-byte shrinkage or recover owner disk capacity.

## Start a fresh roster

From the checkout root, build the service. Use the same executable for all
roles. For a managed user service, follow the
[installed large profile](TEAM_CACHE.md#install-the-large-profile).

```sh
cargo build --locked --release --manifest-path native/service/Cargo.toml --bin forge-service
FORGE="$PWD/native/service/target/release/forge-service"
```

Set `TEST_VOLUME` to an absolute path on an existing writable Linux mount.
Keep voter data on its intended persistent paths. Use private, non-overlapping
owner and router scratch directories.

```sh
umask 077
LAB=$(mktemp -d "${TEST_VOLUME:?set TEST_VOLUME}/forge-large-team.XXXXXXXX") || exit 1
chmod 700 "$LAB"
CONFIG="$LAB/quorum.conf"
SPOOL1="$LAB/router-1-scratch"
SPOOL2="$LAB/router-2-scratch"
mkdir "$LAB/owner-1" "$LAB/owner-2" "$LAB/owner-3" "$SPOOL1" "$SPOOL2" || exit 1
```

Start a fresh dedicated three-voter etcd 3.7.5 cluster using the
[disposable-cluster procedure](QUORUM.md#start-a-disposable-cluster), with
independent persistent voter directories and loopback client endpoints
(e.g. `2379,2381,2383`). Do not attach this profile to a standard team's
voter data or bootstrap.

Run each owner command in its own terminal, setting `FORGE`, `LAB`,
`OWNER_DIR` and `PORT` there. Use `owner-1` through `owner-3` on ports
19101–19103; for six owners, create `owner-4` through `owner-6` and use
ports 19104–19106. Start all selected owners before catalog initialization.

```sh
OWNER_DIR="$LAB/owner-1"
PORT=19101
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_LARGE_BLOBS=1 \
  FORGE_LARGE_INVENTORY=1 FORGE_REQUIRE_EXISTING_STORE=0 \
  "$FORGE" "$OWNER_DIR" "$PORT"
```

After all owners are ready, initialize the three-owner roster once:

```sh
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
  "$FORGE" quorum-init-large "$CONFIG" 2379,2381,2383 19101,19102,19103
```

For six owners, append `19104,19105,19106` as the final argument. Do not
rerun initialization. The bootstrap binds this profile and the two-ack
policy; all routers and control commands need `FORGE_MIRROR_ACKS=2`.

## Start routers and test two clients

Use one terminal per router. Set `FORGE`, `CONFIG` and that router's
exclusive absolute scratch directory (`SPOOL1` or `SPOOL2`) in each shell.
The scratch filesystem must support `O_TMPFILE` and reopening through
`/proc/self/fd`. Each router shares two scratch files of up to 128 MiB each
between foreground requests and repair. Budget 256 MiB per router,
512 MiB total. Repair can reserve at most one of the two files per router.
Both routers may copy the same missing replica concurrently. Only one
can retire the matching repair ticket.

```sh
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
  FORGE_CLUSTER_SPOOL_DIR="$SPOOL1" "$FORGE" quorum-router "$CONFIG" 19000
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
  FORGE_CLUSTER_SPOOL_DIR="$SPOOL2" "$FORGE" quorum-router "$CONFIG" 19001
```

Both listeners are loopback-only. In the client shell set `FORGE`, `LAB`,
`BAZEL` to standalone Bazel 7.6.1, and `TARGET` to a cacheable target that
produces a regular file over 16 MiB. Also set `OUTPUT_REL` to that file's
path relative to `bazel-bin`. Use separate
output bases and route client A and B through different routers:

```sh
"$BAZEL" --batch --output_base="$LAB/client-a" build "$TARGET" \
  --remote_cache=grpc://127.0.0.1:19000 --remote_upload_local_results=true \
  --noexperimental_remote_cache_async --remote_download_outputs=all \
  --execution_log_json_file="$LAB/client-a.json"
"$BAZEL" --batch --output_base="$LAB/client-b" build "$TARGET" \
  --remote_cache=grpc://127.0.0.1:19001 --noremote_upload_local_results \
  --noexperimental_remote_cache_async --remote_download_outputs=all \
  --execution_log_json_file="$LAB/client-b.json"
"$FORGE" explain "$LAB/client-a.json" "$LAB/client-b.json"
bin_a=$("$BAZEL" --batch --output_base="$LAB/client-a" info bazel-bin)
bin_b=$("$BAZEL" --batch --output_base="$LAB/client-b" info bazel-bin)
cmp "$bin_a/$OUTPUT_REL" "$bin_b/$OUTPUT_REL"
```

Require a remote hit for the action in the second execution log and exact
materialized output bytes. Repeat with fresh output bases. This checks
shared catalog use through separate clients and listeners; it is not a
multi-host availability or performance result.

## Strict restart and rollback

Stop and reap both routers, then stop the owners and voters cleanly. Preserve
the bootstrap, all voter state, every owner volume and both scratch paths.
Restart voters on their original data directories. Restart each owner on its
original port and directory with `FORGE_REQUIRE_EXISTING_STORE=1`, retaining
`FORGE_LARGE_BLOBS=1` and `FORGE_LARGE_INVENTORY=1`. Start both routers with
the same config, ports, acknowledgement setting and their original scratch
paths. Do not run `quorum-init-large` again.

```sh
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_LARGE_BLOBS=1 \
  FORGE_LARGE_INVENTORY=1 FORGE_REQUIRE_EXISTING_STORE=1 \
  "$FORGE" "$OWNER_DIR" "$PORT"
```

Check health and capacity, then repeat the client test. For these controls
keep the spool variable unset and use the immutable two-ack setting:

```sh
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 "$FORGE" quorum-status "$CONFIG"
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 "$FORGE" quorum-health "$CONFIG"
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 "$FORGE" quorum-capacity "$CONFIG"
```

## Prefer nearby owner reads

Use the [shared read preference](QUORUM.md#prefer-reads-near-a-router)
with the current owner's `expected_member` from `quorum-capacity`. Keep
the normal two-acknowledgement policy and a dedicated scratch directory
for each router.

```sh
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
  FORGE_NEAR_OWNER_IDS="$NEAR_IDS" FORGE_CLUSTER_SPOOL_DIR="$SPOOL1" \
  "$FORGE" quorum-router "$CONFIG" 19000
```

A large download still verifies one complete copy. If an attempt fails,
the router cannot splice in bytes from another replica.

## Verify action dependencies without changing data transfers

`FORGE_LOCAL_VERIFY` is an optional, per-process setting for this shared
large profile. It defaults off. To enable it, start or restart **every
dedicated large owner first** with `FORGE_LOCAL_VERIFY=1`, retaining
`FORGE_LARGE_BLOBS=1` and the owner's original volume and port. On an
existing roster, use strict reopen. Keep the setting off on catalog
operator and copy-worker commands. For a fresh roster, add it to each
initial owner command above and retain `FORGE_REQUIRE_EXISTING_STORE=0`.
Do not pass it to `quorum-init-large`:

```sh
env -i PATH=/usr/bin:/bin LC_ALL=C \
  FORGE_LARGE_BLOBS=1 FORGE_LARGE_INVENTORY=1 \
  FORGE_LOCAL_VERIFY=1 FORGE_REQUIRE_EXISTING_STORE=1 \
  "$FORGE" "$OWNER_DIR" "$PORT"
```

Repeat for every enrolled owner. Also configure each destination owner
before append and each replacement owner before enrollment. Wait for the
owners to report ready before restarting a `quorum-router` or
`quorum-pool` with the setting. Keep the large profile's existing
two-ack and spool settings:

```sh
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
  FORGE_LOCAL_VERIFY=1 FORGE_CLUSTER_SPOOL_DIR="$SPOOL1" \
  "$FORGE" quorum-router "$CONFIG" 19000

env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
  FORGE_LOCAL_VERIFY=1 FORGE_CLUSTER_SPOOL_DIR="$SPOOL2" \
  "$FORGE" quorum-pool "$CONFIG" 19001
```

The router checks `ContentVerifier/Verify` once for each responding
pinned owner during startup, using the implicit empty blob. The pool
passes the setting to both workers and their replacements; each worker
performs its own startup check. A strict reopen can retain the existing
allowance for one disconnected pin. Every responding owner must have the
verifier and return a well-formed proof for its pinned identity, or the
router refuses startup. This probe checks service capability; it does not
prove that any particular action output exists.

On every `GetActionResult` lookup, the router requests a fresh pinned proof
for each file dependency, including files at or below 16 MiB. The owner
reads and hashes the complete file before returning its compact digest
and size proof. The router checks the single receipt, pinned identity,
clean stream trailers and the final catalog epoch before returning the
action. A missing file or invalid proof cannot establish a dependency. If
no eligible pinned owner supplies a valid proof, or the final fence fails,
the lookup returns an error; it does not return an unchecked action or
write catalog metadata. Tree descriptors are still downloaded and decoded
to find file leaves.

This option does not change CAS downloads: they still stream and verify
the requested payload bytes. Action publication, append, growth and
replacement keep their existing full-byte verification paths. Repair also
keeps the full-byte path unless the repair option below is enabled.
Presence, RAM and the startup probe are never used as payload proof.
The [paired action replay](../native/service/examples/verify-load/SHARED_LARGE.md)
measures the impact on lookup and download traffic separately.
Standard catalogs and guest-lab roles are unchanged. To roll back,
restart routers or pools with this flag unset or `0` first, then restart
owners with it unset or `0`, preserving their original identities and
strict-reopen settings. Check the two-client action hit and materialized
output above after rollout and again after rollback.

For rollback, point clients back to the prior cache endpoint, then stop and
reap these routers. Keep this profile's catalog and volumes intact; never
open its bootstrap with a standard-profile or older binary.

## Candidate: owner-local checks during large repair

`FORGE_LARGE_REPAIR_VERIFY=1` is a default-off setting for the
ordinary durable ticket repair worker in shared-large two-ack routers and
pools. Use it only with a matching build, `FORGE_MIRROR_ACKS=2`, and
`FORGE_LOCAL_VERIFY=1` on the serving process and every enrolled large owner. It does not apply to guest
dispatch, local authority, objects at or below 16 MiB, publication, append,
growth, replacement, or rebuild. The [single-host trial](LARGE_REPAIR_COST.md#measured-transfer)
checked one returning owner. Qualify mixed versions and sustained traffic
on your own devices before a wider rollout.

First confirm every enrolled owner runs with `FORGE_LOCAL_VERIFY=1` and
install the compatible build on each router or pool. Enable the repair flag
on one serving process at a time. An unset process keeps full-stream checks.

Retain the existing spool path and other settings on a single router.

```sh
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
  FORGE_LOCAL_VERIFY=1 FORGE_LARGE_REPAIR_VERIFY=1 \
  FORGE_CLUSTER_SPOOL_DIR="$SPOOL1" \
  "$FORGE" quorum-router "$CONFIG" 19000
```

For a supervised pool, apply the same two verification settings to the pool
process and retain its own spool directory, for example:

```sh
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
  FORGE_LOCAL_VERIFY=1 FORGE_LARGE_REPAIR_VERIFY=1 \
  FORGE_CLUSTER_SPOOL_DIR="$SPOOL2" \
  "$FORGE" quorum-pool "$CONFIG" 19001
```

Do not place the setting on an owner, voter, local-authority or guest command.
Routers or pools with the setting unset continue full-stream checks, so a
mixed rollout keeps each repair attempt on its process's selected path. The
same durable ticket fences completion in either mode.

The source is still fetched as a complete ByteStream into sealed scratch and
fully verified before use. Only the other-owner checks and the destination's
post-write proof become owner-local checks. The destination still receives
the complete replay, commits it durably, then rereads and verifies the
stored object locally before the ticket can retire. A malformed, mismatched,
or ambiguous owner proof blocks retirement and leaves the durable obligation
for retry. A busy owner defers large tickets in its group for the rest of
the page and at least 100 ms. A missing verification method defers them for
five seconds. A malformed per-object proof can still incur a fresh source
read on the next ticket. Check the [traffic measurements](LARGE_REPAIR_COST.md#measured-transfer)
and monitor oldest pending age during rollout.

For rollback, unset `FORGE_LARGE_REPAIR_VERIFY` and restart routers or pools.
Keep `FORGE_LOCAL_VERIFY=1` where its separate action-lookup proof is still
wanted. Owner settings and durable repair tickets do not change.

## Opt in to action publication with one owner unavailable

`FORGE_LARGE_ACTION_ACKS=2` is an optional per-router setting for this
shared large profile only. It defaults to strict three-owner verification.
Use it only with `FORGE_MIRROR_ACKS=2`, on every serving `quorum-router`
or `quorum-pool`. It is separate from `FORGE_LOCAL_VERIFY` and changes no
owner, growth-worker, replacement or local-authority behavior.

First install a binary that understands the setting on every router and
pool, with the setting unset. Then restart each process with both settings
and its existing spool path.

```sh
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
  FORGE_LARGE_ACTION_ACKS=2 FORGE_CLUSTER_SPOOL_DIR="$SPOOL1" \
  "$FORGE" quorum-router "$CONFIG" 19000
```

For a supervised listener, use the same variables on `quorum-pool`.

```sh
env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
  FORGE_LARGE_ACTION_ACKS=2 FORGE_CLUSTER_SPOOL_DIR="$SPOOL1" \
  "$FORGE" quorum-pool "$CONFIG" 19000
```

During a mixed rollout, an endpoint without `FORGE_LARGE_ACTION_ACKS=2` keeps the strict rule.
After all endpoints have restarted, check normal healthy action publication
and readback before using the option during an owner outage.

The exception applies only while catalog state is `active`, with no
prepared append or rebuild, and only to an ActionResult with no directory
or Tree edges. Every referenced file must already have a catalog receipt.
Across the entire action dependency closure, the only tolerated omission
is a fresh connection refusal or reset before response headers from one
specific owner. For
every affected dependency, the other two pinned owners must each return a
full stream that passes the existing digest and size verification. The
router must durably create or refresh a repair ticket for every omission
under the same CONFIG revision before it publishes the ActionResult. The
setting changes only this action-update rule. CAS acknowledgements and the
checks on other RPCs stay the same.

This does not tolerate a missing receipt, `NOT_FOUND`, busy or
`RESOURCE_EXHAUSTED`, application `UNAVAILABLE`, timeout or silence, a
partial prefix, a cooldown hint, a bad pin, an integrity failure, or
omissions from two different owners. Those paths remain strict. A failed
proof leaves the previous ActionResult in place. If the action commit reply
is lost, the outcome is unknown. Check the stored result before retrying.
An earlier confirmed ticket renewal can remain even if publication fails.
Keep the obligation and inspect catalog status. Never clear it manually.

During an accepted degraded update, the admission path has already fully
verified both surviving copies for each affected dependency. There is no
separate CLI report of those per-dependency proofs. Preserve the owner
volumes, bootstrap and router logs. Check `quorum-status` for the active
generation and repair count. Use `quorum-health` to identify the
unavailable owner slot and port, then map it to the catalog pin recorded
as `expected_member` in `quorum-capacity`. Neither status nor health proves
payload bytes. Do not treat an action update response as proof that the
third copy is restored.
Reopen the returning owner on its original port and volume with
`FORGE_REQUIRE_EXISTING_STORE=1`. Keep a compatible router or pool running
to drain repair. Wait for `quorum-health` to report the owner healthy and
`quorum-status` to report `repairs: 0`; ticket retirement follows fresh
verification of the repaired copy. Then repeat the client action hit and
compare the materialized output bytes from the test above.

To roll back the admission exception, unset `FORGE_LARGE_ACTION_ACKS` and
restart the routers or pool. New action updates return to strict three-owner
verification. Previously acknowledged actions and repair tickets remain;
finish repair before depending on restored redundancy.

## Boundaries

- One unavailable owner can leave a durable repair obligation after a
  two-owner CAS acknowledgement. New action publication still requires
  three verified dependency copies unless the opt-in [exception above](#opt-in-to-action-publication-with-one-owner-unavailable)
  applies. Restore the original pinned volume and check repair status before
  relying on new action hits.
- Interrupted RPCs may need a client reconnect or retry. A large read can
  try another pinned owner within its deadline, but completion of an
  in-flight RPC is not guaranteed.
- Use the procedure below to add storage in groups of three.
- Use the [large replacement and rebuild procedure](QUORUM_REPLACE.md#replace-a-large-owner)
  only with compatible readers and a large recovery coordinator. For the
  explicit v5 protected shared-large receipt-retirement workflow, use
  [large receipt pressure](LARGE_RECEIPT_PRESSURE.md). Its
  `quorum-large-turnover` command supports only `protect`, `candidates`,
  `plan`, `mark`, `cancel` and `retire`. It has no `enable` or `sweep` mode.
  Retirement releases receipt slots only. It does not delete owner payloads,
  imply catalog physical-byte shrinkage or recover owner disk capacity.
  The default remains unchanged. Drain old binaries before enabling v5 and
  prevent them from reopening the catalog, since older binaries refuse v5.
  [Large owner sweep](LARGE_VOLUME_REUSE.md) is a separate command for
  one stopped owner. Standard reclaim and sweep remain unsupported.
  Do not mix standard and large owners
  or use retention, owner tracking, prefill or edges.
- `FORGE_LOCAL_VERIFY` stays off unless explicitly enabled on every large
  owner before the serving router or pool. Its scope is fresh action lookup
  dependency proof only; it does not replace owner pins, receipt checks,
  three-copy action publication, payload downloads, repair or growth.
- One machine is one failure domain. This is a lab profile, not production
  qualification.

## Sealed uploads with a delayed owner

This policy applies only to immutable ByteStream CAS writes replayed from
sealed scratch on the active shared-large two-ack route. Buffered writes,
prepared placements, member replacement and action publication retain
their existing policies.

The peer budget is five seconds through 16 MiB and eight seconds for
larger files. The remaining request budget can shorten it. Each sealed
upload still attempts every member, so a silent member can cost that
wait repeatedly. The per-owner `deadline_failures` counter includes
these timeouts even on a successful two-copy write. An omission requires request DATA handed to
the local HTTP/2 transport, no response delivered to the upload task by
that cutoff, and replay stopped between successful scratch reads. The
owner's outcome remains unknown. Even a complete reply may still be
buffered below the router's decoder when the timer expires. An observed
hard refusal or an incomplete reply after observable response headers
prevents publication through this exception.

Success still requires two exact pinned acknowledgements and an atomic
catalog receipt with a repair obligation under the admitted placement.
A second omission prevents publication. Restore the original pinned
owner on its original volume using strict reopen and check repair debt
with the [status and health commands](#strict-restart-and-rollback).
Repair clears the exact ticket only after freshly verifying the bytes on
all three pinned owners. A late reply alone cannot clear it. Use the
[acceptance checks](VERIFICATION.md#check-a-silent-owner-during-sealed-upload)
to exercise the cutoff and verify the two surviving copies during repair.

## Online append

Use the [large quorum append procedure](QUORUM_GROWTH.md#large-quorum-append)
with matching append-capable readers and coordinators. Keep the original
bootstrap and voter state and give the coordinator a scratch directory
separate from the serving routers. The append procedure changes placement
while preserving the old volumes. Check status after an interruption
before choosing to resume or abort. Finish or cancel any pending append
before starting a replacement. Reopen the original volume in strict mode
when it is still available.
