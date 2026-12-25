# Verify action outputs where they are stored

## Decision

Keep streamed verification as the default. On trusted loopback, set `FORGE_LOCAL_VERIFY=1` on every standard owner first, then on the cluster authority. Leave it unset on edges, forwarding frontends and retaining stores. Reverse the rollout order to disable. An old owner can still serve data but lacks the private verification method. A strict publication requiring that owner will fail. A lookup may try another replica.

A cache hit needs evidence that outputs still exist intact. Streaming complete outputs through the authority spends bandwidth to discard them. A presence query cannot detect corruption. Reusing a previous result could hide a subsequent change. Instead, each owner performs a fresh full store check under a shared read lock and the existing blocking worker limit. Cancellation does not release the worker early. This acquires no lease beyond the check.

The authority sends a pinned unary request with a 64-byte message limit in each direction under the existing transfer and outbound budgets. It accepts one matching member header and the exact digest and length. The header catches accidental misrouting. A dishonest peer could echo the request, so this protocol requires trusted processes. Never treat the reply as proof of received blob bytes.

Publication still checks all required replicas and persists repair obligations with a degraded update. A malformed success is a hard failure. There is no automatic streaming downgrade. A lookup needs one valid replica per dependency. Public ByteStream reads, CAS writes and migration are unchanged.

## Evaluation

[Paired trials](../VERIFY_LOAD.md) track interface traffic, CPU placement and latency separately. This shifts work onto the owners. Keep the mode optional pending concurrent and persistent-storage trials.

## Receipt framing

The generated unary client drained a conflicting second message and merged terminal metadata over the initial headers. The wire fixture reproduced an incorrect strict publication. Decode the unary method as a stream under one deadline. Require a single matching initial member pin, exactly one matching entry, clean end of stream and a single successful terminal status without a second identity. Test both acknowledgement policies.

## Automatic repair

The same authority setting also applies to background recovery. Enable
every trusted owner first. With a mixed fleet an unavailable verification
method can leave repairs pending, including after a successful copy.
Disable the setting on the authority first when rolling back.

Stream and verify the first healthy replica at the authority. It supplies
the bytes for any subsequent writes. Check other replicas in place using
the same fresh verification as action publication. A missing copy is a
candidate for repair. Other errors abort the attempt. Finish checking
the full group before writing. After each write require a new check at
that destination before reporting completion. A failed check leaves the
record pending for another pass. No receipt survives the operation.

This avoids exchanging whole objects just to discard the bytes. Checking
every owner locally first would require a second source read for a repair.
The chosen order preserves one complete source read, one transfer permit
and one worker. The private checks also use the shared outbound unary
budget, so contention can delay a repair. Manual repair and reconciliation
continue to stream all copies. Measure interface bytes, CPU and time to
drain separately from physical storage I/O.
