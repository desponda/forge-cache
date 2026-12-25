# 0014. Separate store creation from required reopen

## Decision

Set `FORGE_REQUIRE_EXISTING_STORE=1` on an initialized owner or
cluster authority that must survive restarts on its existing volume.
Keep creation explicit in deployment procedures. Leave the setting
unset for a first boot so existing deployments can provision stores.

A standard owner requires its persisted member ID. A retaining owner
has no cluster identity. An authority requires the committed placement,
membership and corresponding action index receipt. A missing volume,
partial store or inconsistent authority must fail before readiness.
Existing recovery of the database and segment still runs. Strict reopen
does not imply a read-only open.

## Why check at process start

An init container can report bad mounting early, but Kubernetes can
restart a container within the same pod without rerunning init. The
process opens the files and owns the segment lock. It can distinguish
a missing identity or receipt from a recoverable store. A file-presence
probe cannot do this. An unconditional create on an empty mount could
silently replace the identity the router pinned.

## Failure boundary

Keep the old volume fenced and verify the external claim binding and
known bytes. Another valid store or a consistent rollback of all files
can pass local checks. The [recovery guide](../VOLUME_RECOVERY.md)
describes these limits, recovery after disk exhaustion and how to
verify restored action dependencies. [Linux tests](../VERIFICATION.md#persistent-volume-recovery)
cover refusals and retry behavior.
