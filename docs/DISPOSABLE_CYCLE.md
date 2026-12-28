# Mixed-size turnover on a rolling one-copy fleet

The dedicated large cycle owner is an opt-in Linux CAS role for one-copy
rolling fleets. A single owner admits small batch objects and ByteStream
objects through 128 MiB against the same sealed byte, object and part
budgets. Under pressure it can retire cold manifests and reuse their
unshared storage. Action shards stay separate. A surviving action record
whose dependency has been evicted becomes a cache miss on the next lookup.
A hit can still lose its only copy before the client's download.

The unary transfer limit is 3 MiB. Use ByteStream for large objects. Each
large edge has its own spool with two reservations and at most 256 MiB
reserved. The owner also bounds concurrent staging. Pressure admission can
inspect at most eight candidates and retire at most four victims across a
unary batch or a streamed write. A read pins its manifest while it uses the
bytes, so pinned data can reduce the space available to admit a write.

An ordinary admission refusal before retirement leaves resident objects in
place. It may consume their in-memory second chance. Successful rows of a
batch are held through that batch's decisions. An acknowledgement means the
object was installed durably. Future pressure can evict it. A write to an
unavailable owner fails without writing to another slot.

## Provision and enroll

Use a cycle-capable binary on every participant. Start from fresh private
directories on the intended volumes. Set `FORGE` to the absolute path to
that binary. For each CAS owner, set the same three explicit positive
limits at provisioning and on every start. Run these commands in a shell with those limits set.

```sh
install -d -m 700 "$OWNER_DIR"
pin=$(
  env -i PATH="$PATH" FORGE_MAX_BYTES="$BYTES" \
  FORGE_MAX_OBJECTS="$OBJECTS" FORGE_MAX_PARTS="$PARTS" \
    "$FORGE" prepare-member --large-cycle "$OWNER_DIR"
) || exit 1
env -i PATH="$PATH" FORGE_LARGE_CYCLE_PIN="$pin" FORGE_MAX_BYTES="$BYTES" \
  FORGE_MAX_OBJECTS="$OBJECTS" FORGE_MAX_PARTS="$PARTS" \
  "$FORGE" "$OWNER_DIR" "$OWNER_PORT"
```

The byte limit is at most 9,223,372,036,854,775,807 and the part limit is
at most 262,144. Keep the pin and quota settings with that volume. The
owner listens on loopback. At serving time, `FORGE_MIN_FREE_BYTES` can reserve filesystem
headroom independently of the sealed quotas. Keep staging space and index
overhead in the volume budget. For compact owner-local action-read proofs,
enable `FORGE_LOCAL_VERIFY=1` on the edge and all of its eligible CAS owners,
including replacement or growth candidates. The owner still verifies the
whole object's bytes. Action publication checks the dependency bytes.

Use `disposable-turnover-layout FILE CAS_MEMBERS ACTION_MEMBERS` with
`FILE` named `layout` or ending in `.layout`. Supply the ordered, pinned
`PORT=PIN` lists. Use cycle owners for the entire CAS list and separately
prepared standard members for action storage. The command validates the
CAS owner types and writes a distinct sealed cycle layout. Use the existing
[action binding and startup](DISPOSABLE_CACHE.md#independent-action-shards) procedure.
Initialize and bind fresh roots with the [rolling fleet procedure](OWNER_ROTATION.md#set-up-the-fleet-once).
Start each edge with `disposable-live-edge FILE ROOT PORT --fleet FLEET_SHA256 --spool DIR`.
Use an exclusive canonical empty spool per edge. Cycle layouts require a
rolling root and reject RAM caching and download handoff. Use
`disposable-live-capacity FILE ROOT --require-writable` to check the pinned
fleet before sending traffic. Logical live bytes and segment occupancy are
capacity observations. Device write cost requires separate measurement.

## Bind a disposable volume to a Pod UID

For trusted local Linux startup, use a dedicated empty mode-0700 child
owned by the service UID on a disk-backed emptyDir. Arrange write access
to the parent when provisioning the mount, then create the child as that
UID. First use requires a separate authorization from durable placement
control. With the same quota variables as above, run
`forge-service pod-cycle-init ROOT POD_UID` once and retain its printed pin
with the admitted Pod UID. Start or restart using the retained pin and
the canonical lowercase Pod UID supplied by the launcher. Leave
`FORGE_LARGE_CYCLE_PIN` unset for these commands.

```sh
"$FORGE" pod-cycle-init "$ROOT" "$POD_UID"
```

```sh
"$FORGE" pod-cycle-owner "$ROOT" "$POD_UID" "$ENROLLED_PIN" "$OWNER_PORT"
```

Startup checks the local record, quotas, directory and file identities,
then strictly reopens the cycle store and checks its member pin before
binding loopback. The root and store are locked during serving. An
incomplete init or a missing disk requires operator reconciliation.
A new Pod requires fresh enrollment. An empty disk cannot establish first
use on its own. Ready, Pod name and Pod IP supply no enrollment proof.

Keep the volume exclusively owned and do not edit, copy over, or restore
these files in place. File identities detect ordinary substitutions with
different inodes. An in-place overwrite can preserve an inode. The
existing redb opener can touch that index header before the cycle pin
check refuses it. A foreign member pin prevents payload recovery and
readiness. This local check provides no Kubernetes attestation or remote
transport. The existing chart still serves its gated loopback profile.

## Change owners or roll back clients

Use the [replacement procedure](OWNER_ROTATION.md#prepare-a-fresh-candidate-and-select-it)
for a lost owner. To append capacity from one Linux admin host with access
to every control root, use [`rolling-expand` preview, apply and resume](OWNER_ROTATION.md#add-capacity-from-one-admin-host).
The [manual growth procedure](OWNER_ROTATION.md#add-capacity) remains
available for roots on separate admin hosts. The companion reads the
sealed layout and existing receipts during preview. Apply and resume
use the service's typed candidate and capacity checks. Keep the operation
directory if any root advances or a reply is lost.
Use fresh, empty, typed cycle candidates, the current head and complete
fleet reports. Keep the original layout and action roster. Fence a lost
owner and its writers before selecting a fresh pin on a new port. Never
reuse the retired pin. Prepare and activation check the candidate's typed
identity. An ordinary large owner at a prepared address blocks activation.
Restore the matching cycle candidate to resume that head. Old eligible
homes may still serve after growth. Only clean opening absence or a typed
opening disconnect can permit fallback. Bad pins, corrupt data and
incomplete proof fail closed.

The cycle store has its own `index.cycle.v1.redb` and member seal. Cycle
data RPCs require the typed `cycle-v1.` pin in
`x-forge-static-replica-v1`. Exact identity is required on a clean
opening miss too. An ordinary owner or older protocol cannot stand in
for that identity. Reopen a cycle owner with a compatible binary and its
original directory, pin and limits. For rollout, keep the prior cache
routable and qualify a separate cycle endpoint before redirecting clients.
For rollback, switch clients back to that retained endpoint. Leave the
cycle roots and stores intact for diagnosis or forward recovery. There is
no in-place store conversion or roster downgrade.

## Filesystem exhaustion remains a separate gate

An ordinary capacity refusal before mutation leaves residents intact.
Once the owner starts a guarded retirement or publication, a storage-full
error fences the writer and signals shutdown. If the RPC returns the
wrapped error, the caller sees a hard failure. Shutdown can also interrupt
the reply. A retired manifest may already be gone and earlier batch rows
can be durable without acknowledgements. Use strict reopen with the
original pin and quotas to reconcile survivors before retrying.

The Linux replay test injects ENOSPC after a durable retirement and checks
the error, fence, stop signal, inventory and exact surviving bytes on
reopen. Physical device exhaustion during writes or sync, power loss and
lost RPC replies still require qualification. See the
[Linux commands and results](VERIFICATION.md#mixed-size-one-copy-turnover).

## Trusted local first use with a separate control record

On trusted local Linux, create two empty service-owned 0700 directories
at absolute canonical paths. Keep CONTROL on durable controller storage
and MEDIA on the exclusive owner volume. Keep both original roots and
the same explicit cycle quotas. The local operator must prevent unrelated
writers, alternate control roots, and restore or rollback of these files.

```sh
"$FORGE" pod-cycle-direct-authorize "$CONTROL" "$MEDIA" "$POD_UID"
"$FORGE" pod-cycle-direct-init "$CONTROL" "$MEDIA" "$POD_UID"
"$FORGE" pod-cycle-direct-owner "$CONTROL" "$MEDIA" "$POD_UID" "$OWNER_PORT"
```

Authorize publishes the single-use record without creating a store.
Init spends it before writing media and prints the exact committed pin
only after the control record sync. Keep that pin for operator enrollment.
If a committed reply is lost, exact init replay checks the retained volume
binding and prints the same pin. A spent record or incomplete staging file
requires reconciliation. This holds even if a complete-looking volume exists.
Never authorize an empty replacement for the same incarnation.

Start and restart with the third command. It strictly opens the same
physical owner and does not initialize blank media. The cycle format and
typed loopback service are unchanged. Directory identity provides
continuity under local custody. It cannot prove physical durability or
attest a remote Pod. This path changes no routes and leaves the chart gated.

After the separate authorization command, an operator can instead start
and restart with one invocation:

```sh
"$FORGE" pod-cycle-direct-owner "$CONTROL" "$MEDIA" "$POD_UID" "$OWNER_PORT" --consume-authorized
```

The explicit final option uses the same grant and holds both roots through
initialization and serving. On first use it records the grant as spent
before changing MEDIA and syncs the committed pin before opening a listener.
With a committed record it strictly reopens the same pinned store. A bind
failure after commitment can be retried with the same command and roots.
A spent or incomplete record still requires reconciliation. The process
prints the normal listener address and does not print a pin. Enrollment
still requires independent identity and route proof. This option grants no
new startup authority and does not authorize replacement after volume loss.

Cycle-owner `FindMissingBlobs` checks committed metadata using one lazily
opened object table per request. Each digest still requires an exact size
check, and an uncertain index refuses the request. The view lasts only for
the synchronous store read. Action proof and ByteStream reads still verify
the referenced bytes.
