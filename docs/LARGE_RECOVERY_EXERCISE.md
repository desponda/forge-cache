# Recover and expand a local large two-ack cluster

Use an isolated Linux host or guest, one action authority and dedicated
large owners on trusted loopback. Use the same build of `forge-service`
for owners, authority and operator commands. This exercise creates one
outstanding repair, demonstrates why growth refuses it, repairs the
original owner and appends a triple on the same authority.

## 1. Start the exercise

Open a clean Bash session with the service binary on `PATH` and no inherited
`FORGE_*` settings. Set `TEST_VOLUME` to an existing absolute directory
on the intended disposable filesystem. Reserve ports 19000, 18080,
19101–19103 and 19201–19203 for this exercise.

```bash
umask 077
LAB=$(mktemp -d "${TEST_VOLUME:?set TEST_VOLUME}/forge-large-recovery.XXXXXXXX") || exit 1
ACTIONS=$LAB/actions
SCRATCH=$LAB/scratch
mkdir "$ACTIONS" "$SCRATCH" "$LAB"/owner-{1,2,3,4,5,6} || exit 1
df -Pk "$LAB"
df -Pi "$LAB"
declare -a owner_pid=()
authority_attempt=0

start_owner() {
  local slot=$1 port=$2 strict=$3
  FORGE_LARGE_BLOBS=1 FORGE_LARGE_INVENTORY=1 FORGE_REQUIRE_EXISTING_STORE="$strict" \
    forge-service "$LAB/owner-$slot" "$port" >"$LAB/owner-$slot.$strict.log" 2>&1 &
  owner_pid[$slot]=$!
}
start_authority() {
  local strict=$1
  shift
  authority_attempt=$((authority_attempt + 1))
  authority_log="$LAB/authority.$authority_attempt.log"
  FORGE_CLUSTER_SPOOL_DIR="$SCRATCH" FORGE_MIRROR_ACKS=2 \
    FORGE_CLUSTER_DASHBOARD=1 FORGE_INVENTORY_PORT=18080 \
    FORGE_REQUIRE_EXISTING_STORE="$strict" \
    forge-service cluster "$ACTIONS" 19000 "$@" >"$authority_log" 2>&1 &
  authority_pid=$!
}
repair_status() { forge-service repair-status "$ACTIONS"; }
capacity() {
  curl --noproxy '*' --fail --silent --show-error --max-time 5 \
    http://127.0.0.1:18080/api/capacity
}

start_owner 1 19101 0
start_owner 2 19102 0
start_owner 3 19103 0
```

Wait for the expected loopback address in each owner's log and check its
process is still alive. Then start the authority.

```bash
start_authority 0 19101,19102,19103
# After authority readiness, run these from the same host, namespace and UID.
repair_status
capacity
```

Require `"generation":"1"`, group 0 with zero entries and zero logical bytes,
and a complete capacity sample with all three owners reporting `ok`.
Space repair status samples by at least one second throughout the exercise.
The authority needs exclusive use of the absolute scratch directory on a
filesystem that supports `O_TMPFILE` and read-only reopen via
`/proc/self/fd`. Budget for two shared 128 MiB scratch reservations, plus
[owner staging, stored copies, indexes and headroom](LARGE_OBJECTS.md#capacity-and-transfer-cost).
Capacity reports configured quotas and sampled space. Admission can still
refuse under concurrent load.

## 2. Lose one owner and observe the repair obligation

Use a REAPI ByteStream client on the default instance with SHA-256 and
identity encoding. First write and read a known control object through
port 19000 with all owners up. Keep the expected bytes and record the
length, digest and upload resource name for every confirmed write. Then
stop owner 3 and wait for that process to exit.

```bash
kill -TERM "${owner_pid[3]}" && wait "${owner_pid[3]}"
```

With that owner down, upload a distinct known object above 16 MiB, such as
16,777,253 bytes, through the same authority. Require a clean terminal
status and the exact committed size. Query the same upload with
`QueryWriteStatus` and require `complete=true` with that size. Read the
exact bytes through the authority and both survivors.

```bash
repair_status
capacity
```

In an otherwise idle fixture, the queue must show one entry of that
length in group 0. The capacity view is incomplete while the owner is
down. During the outage, a locally classified peer disconnect can allow
two pinned durable replies plus committed debt. For a sealed upload
the disconnect must precede local replay for that peer. Two failed
owners, an unexpected pin, an ambiguous replay or a local timeout does
not qualify. Check ambiguous writes by status and retry the same
immutable object from offset zero when needed. Action publication still
requires all three verified copies of every output dependency.

## 3. Confirm growth refuses debt, then restore the owner

Start the incoming owners in fresh directories and wait for all three
listeners. Keep the current authority and client connection running.

```bash
start_owner 4 19201 0
start_owner 5 19202 0
start_owner 6 19203 0
# After all three are ready, attempt the append with owner 3 still down.
forge-service grow-live "$ACTIONS" 1 2 19201,19202,19203
```

For this deliberate refusal, require a nonzero exit with the diagnostic
`repair backlog is not empty`. Run `repair_status` at least a second after
the previous sample and verify generation 1 still has the exact obligation. The
acknowledged blob must still read through port 19000. Preserve the
diagnostic if the command exits for another reason.

Verify the [original mount and volume](VOLUME_RECOVERY.md#verify-the-mount-before-opening-a-store)
and keep the owner index, payload segment and identity together. Then
reopen the same owner with the same profile, limits and port.

```bash
start_owner 3 19103 1
# After readiness, repeat these samples at intervals of at least one second.
repair_status
capacity
```

After owner readiness, allow up to 60 seconds for a successful
generation-1 sample with zero entries and zero logical bytes in this
exercise. This is a test deadline. Repair can take longer because its
probes, payload transfers, retries and durable retirement have separate
bounds. A failed sample leaves the queue state unknown. If the deadline
expires, preserve the result and check the authority log, original owner
pin, free space, quota and scratch pressure before attempting growth.
Keep the debt intact. After drain, require clean full reads
of the recorded object directly from ports 19101, 19102 and 19103.
Check byte equality, length and SHA-256. Drain and inventory establish
metadata state. Exact payload reads establish the repaired copies.

## 4. Qualify, append and recover safely

Require zero debt in every group, a complete pinned capacity sample for
the committed owners, and large inventory on every committed and proposed
owner. Check destination quotas and free blocks and inodes separately from
the authority scratch budget. The large-aware dashboard reports only
committed members. The append itself checks the proposed pins and inventory.

```bash
forge-service grow-live "$ACTIONS" 1 2 19201,19202,19203
```

During the bridge, the authority fences repair admission and requires
all three source acknowledgements. Moving writes must first reach
all three destination owners. Foreground requests can be refused during
the copy or audit. A successful command must report `generation=2`.
After success, run `repair_status` and `capacity` and confirm generation
2 and both groups. Two-ack service resumes on the committed placement.
For each known digest, use the `group` field from
`/api/lookup?hash=HEX` on the same loopback dashboard to identify its
assigned group. Read its exact bytes through port 19000 and every owner
in that group. Keep both port lists and leave old copies intact.

- For a confirmed refusal before publication, verify the previous
  generation and the acknowledged data. Fix the reported cause, then
  require healthy pins and zero debt before retrying the same generation,
  weight, ports and destination identities. Completed destination copies
  may remain and are reverified on retry.
- If the reply is lost, establish the committed generation before retrying.
  An active generation-2 status confirms the switch. A generation-1
  sample can precede publication. If the outcome remains unclear, pause
  writes, preserve the action volume and both sets of owners, then stop
  and reap the authority. Restore the recorded owners strictly and try
  `start_authority 1 19101,19102,19103 19201,19202,19203`.
  If startup fails, reap that process and check `$authority_log`.
  Retry with `start_authority 1 19101,19102,19103` only if the log says
  `large cluster groups differ from committed membership`. For other
  errors investigate the pin, volume or placement receipt. Each start
  uses a fresh log. Keep `placement.v1`, `members.v1` and any
  `members.pending` intact.

For a planned strict reopen after success, stop and reap the authority
before using the full generation-2 list.

```bash
kill -TERM "$authority_pid" && wait "$authority_pid" &&
  start_authority 1 19101,19102,19103 19201,19202,19203
```

Check readiness, generation and the same acknowledged blobs. At exercise
end, stop and reap only the processes started here and retain the logs,
volumes and client ledger.

## Reproduce with the checked-in client

The Linux integration fixtures generate the artifacts, drive the real
ByteStream client and verify the repaired and moved copies independently.

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --test large_healthy_append \
  large_two_ack_growth_requires_repair_and_preserves_two_ack_after_cutover \
  -- --exact --nocapture --test-threads=1
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --test large_growth_loss \
  large_two_ack_aborted_append_keeps_old_debt_and_retries_on_the_same_authority \
  -- --exact --ignored --nocapture --test-threads=1
```

To exercise a full ledger, use the separate restart fixture below. It
uses synthetic metadata to fill the row budget around actual acknowledged
work. It checks the refusal of a new degraded write and recovery of the
earlier obligation, even when the refused bytes reached both survivors.

```sh
CARGO_BUILD_JOBS=1 cargo test --offline --locked \
  --manifest-path native/service/Cargo.toml --test large_ledger_reopen \
  full_large_ledger_preserves_acknowledged_work_across_refused_restart \
  -- --exact --nocapture --test-threads=1
```

See [repair status](REPAIR_STATUS.md), [large recovery](LARGE_REPAIR.md)
and [append deadlines and recovery](LARGE_CLUSTER.md#deadlines-and-cancellation).
The exercise covers a local owner process fault on shared hardware.
