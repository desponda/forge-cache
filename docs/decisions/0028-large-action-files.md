# 0028. Allow a large Bazel file to participate in a cache hit

## Problem

The large owner can store 128 MiB. The original 64 MiB budget for all
dependencies of one action meant Bazel could upload that artifact and
still have to rerun the action. An artifact exactly at the CAS limit
often comes with a small manifest or build log.

## Decision

Only a large local authority accepts up to 128 MiB per file and
192 MiB across all distinct dependencies. That leaves the previous
64 MiB of room alongside one maximum file. Logs still have a combined
64 MiB cap even if the same content appears as a file. Directory
descriptors and referenced leaves use the same accounting. The 1 MiB
result limit and existing traversal and batch limits remain in effect.

A larger global limit would also raise worst-case work for standard
deployments. A limit of 128 MiB for the entire result would disallow
the companion file. The extra allowance bounds work per proof. The
router streams payloads and retains bounded metadata. It verifies all
three required copies on publication, even when two acknowledgements
can admit a CAS upload with pending repair. An action hit needs a
verified readable copy of every dependency. The proof has a 25-second
deadline on the serving path. A live append allows 45 seconds per
action for its final audit. A slow disk can still cause a timeout.

The supervisor checks the selected profile before opening any stores.
It holds the scratch directory lock while claiming the cache root and
hands the router the same open file description. Reopening the path
after dropping a test lock would leave a race in which two supervisors
could both initialize new stores against a single scratch directory.
The router checks the directory identity and probes the filesystem.
Only the router allocates active scratch on that lease.

## Verifying a file without transferring it

A client often checks an action before deciding which outputs to download.
Streaming a maximum-size file just to decide whether a lookup can succeed
consumes 128 MiB of owner-to-router bandwidth. A presence query would miss
changes to the stored bytes. Reusing an old proof would also hide corruption.

An explicit large authority can instead [ask an owner to verify the file](../LARGE_ROUTER.md#opt-in-to-action-dependency-verification).
The pinned owner checks the full committed object and returns the digest
and size. The router checks the complete reply. Directory descriptors
still need decoding at the authority. Each unique file, including a leaf
of a directory, needs a fresh proof. Running work retains its transfer
and storage capacity through cancellation. A client download still
requires a separate verified read.

This setting is off by default. Enable the dedicated owners first.
Publication, repair and membership changes retain their streamed checks.
A new placement or append fails if an owner cannot prove support. Strict
reopen keeps the existing allowance for one disconnected endpoint at
capability discovery. Every responding endpoint must pass the verifier
probe. Disable the authority option before rolling back owners.

## Recovery and downgrade

Keep the original owner volumes, ports and profile on restart.
The authority retains its standard action index. The large owners
retain separate indexes. Reopen externally managed groups first.
Strict reopen checks the committed placement and supervises only
the original triple. A changed or missing scratch directory can
prevent startup. Preserve stores and inspect the error before retrying.

The on-disk layout has no new version. An earlier binary enforcing
the 64 MiB budget can refuse a previously accepted result or stop a
growth audit. Keep the matching binary available. To return to the
earlier behavior, restore a consistent pre-change backup or start an
independent empty cache. Preserve the original while verifying recovery.

## Evidence

The [launcher and process checks](../VERIFICATION.md#persistent-large-files)
exercise the file ceiling with a sidecar, strict reopening, conflicting
scratch users, pressure, repair and growth. They cover separate trials
on one physical host. Sustained read amplification and independent
host failures are still open.
