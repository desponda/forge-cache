# Reclaim historical shard copies

[Weighted growth](decisions/0008-weighted-growth.md) leaves historical copies on former owners after switching placement. Use offline reclamation to remove those manifests from one owner at a time. The command checks all three copies on the current shard for each selected digest before removing its historical copy. Keep the entire action directory and all enrolled owner directories intact.

## Run a bounded pass

Inspect the current generation and ordered triples first.

    service=native/service/target/release/forge-service
    "$service" inspect-cluster "$ACTION_DIR"

Stop the router, every current owner and other maintenance commands. Use the original quota environment. Supply every current directory in the exact triple and port order from inspection, including the source. For a three-group cluster at generation two, the following previews up to eight historical copies on port 9101.

    "$service" reclaim preview "$ACTION_DIR" 2 9101 8 start \
      "$DIR_9101" "$DIR_9102" "$DIR_9103" "$DIR_9201" "$DIR_9202" "$DIR_9203" \
      "$DIR_9301" "$DIR_9302" "$DIR_9303"

Repeat with `apply` and the same input cursor to remove the previewed manifests. Save the `next_cursor` from the successful apply summary and pass it in place of `start` on the next invocation. End the pass at `next_cursor=done`. Repeat from `start` for each source port. Use a fresh preview after any restart or maintenance that may have changed the result. Begin a new scan at `start` after a generation change or to discover keys inserted before a saved cursor.

The command takes exclusive locks on placement, the action store and every enrolled owner. It checks the requested generation and all ordered member identities before processing any victims. A cursor binds the exclusive digest boundary to the complete membership and source port. Preview and apply both verify the current replicas and audit the source. A preview releases the locks when it exits. Apply checks the stores again.

Each invocation fetches one page of up to 128 ascending CAS rows and accepts a victim budget from 1 through 8. A page with zero victims can still return a continuation cursor. Each reported `digest` and `size` identifies one selected historical manifest. The summary gives inspected rows, victims and logical object bytes. A replica with a missing manifest, mismatched size or corrupt payload blocks removal of that victim. The source must contain only CAS, and an off-shard row must belong to that group in a previous placement. Entries assigned to the source by the latest placement are skipped.

## Recover from an interruption

Treat each removal as a separate durable index transaction. If a command fails or is interrupted, earlier removals might have committed. Resolve the reported lock, identity, capacity or integrity problem first. Reopen the stores and retry using the cursor supplied to the failed invocation. Already removed manifests are absent on the retry. A stale cursor after a membership change requires a fresh inspection and a new pass. Preserve every directory after an uncertain index commit and let redb recover it on reopen. A replica which fails verification needs separate recovery before a retry.

The source audit protects shared chunks and rejects unexpected ownership metadata. Its existing limit is 262,144 chunk references plus action rows per audit. Use a configured part limit of at most 262,144. A page with victims audits the entire source once and updates the in-memory reference counts after each commit. This can still read and hash 64 GiB of logical source data per page at 256 KiB per reference, plus the selected objects and replica verification. The placement check assumes the original directories. Never substitute snapshots or clones with matching IDs. The victim and page limits bound the selected metadata and current-replica checks. They do not bound downtime to a fixed duration. Allow for up to 25 open stores with 16 MiB of index cache each, the audit's bounded ownership map, and object buffers up to 16 MiB. Reserve index space for transaction commits even when the payload segment has reached its configured limit.

## Recover physical space separately

The logical bytes in the summary may include shared chunks. Apply removes each historical manifest and chunk index entries with zero remaining owners. The payload segment is left intact. Keep the affected owner offline to run the existing audited `maintenance trim DIR` for an unreferenced suffix or `maintenance compact DIR` for a bounded relocation pass. Use the physical byte counters from those commands when planning space recovery. Recheck placement with the original ports, then verify a routed read, current replica presence and an action whose outputs include a moved digest after restart.

## Verify the fixture

Run from the repository root on Linux. Use the default debug profile for the
durable-removal checkpoint.

    cargo test --offline --locked --manifest-path native/service/Cargo.toml --bin=forge-service reclaim
    cargo test --offline --locked --manifest-path native/service/Cargo.toml --test reclaim_lifecycle single::

The previous driver is available in Git at `cb86176:scripts/native-reclaim.mjs`.

The Linux debug fixture kills the command after its first durable removal and retries from the original cursor. It runs a weighted expansion and checks wrong identities, stale generation, held locks, a source action, excessive budget, configured capacity refusal and corruption on the third current replica. It induces a later victim's missing replica after an earlier removal, restarts the affected owners, and retries from the same input cursor. It verifies exact bytes, placement and membership files, the source segment, direct owner placement and action results. Rust tests cover an additional growth generation, shared chunks at payload capacity, and continuation across a scan-only page. These checks exercise private stores on one host. Independent replica failure domains, power-loss behavior and maintenance time on real volumes remain [production gates](PRODUCTION.md).
