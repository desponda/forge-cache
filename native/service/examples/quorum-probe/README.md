# Quorum REAPI probe

Run the probe against an isolated lab router on IPv4 loopback. It uses REAPI
and ByteStream and leaves fault injection and router selection to the caller.

```sh
CARGO_BUILD_JOBS=1 cargo build --offline --locked \
  --manifest-path native/service/Cargo.toml --example quorum-probe
probe=native/service/target/debug/examples/quorum-probe
"$probe" seed 9092 0 2
"$probe" verify 9093 0 2
# With both routers and the owner triple healthy, use a fresh race range.
"$probe" race 9092 9093 8
# With metadata quorum unavailable, use fresh IDs.
"$probe" unavailable 9093 1000 2
# After metadata quorum recovery, inspect all externally visible state.
"$probe" missing 9093 1000 2
# With metadata quorum healthy and one storage owner down, use seeded IDs.
"$probe" read-only 9093 0 2
# With metadata quorum healthy and all three storage owners down, use seeded IDs.
"$probe" owner-outage 9093 0 2
# After owner recovery, inspect the reserved companion range and original data.
"$probe" missing 9093 2147483648 2
"$probe" verify 9093 0 2
```

Ranges are half-open and `COUNT` is 1–32. Primary record IDs are 0–2147483647.
`missing`, `owner-audit` and `owner-absent` also accept the reserved upper half of the 32-bit ID space.
`read-only` verifies the primary range and attempts writes to its companion
range, starting at `FIRST + 2147483648`. Give `unavailable` its own unused
primary range. Reuse the same IDs across routers when checking the same records.
Use a single owner triple for the `read-only` scenario, so the stopped owner
is required for every attempted write.
Each record's action has a file output, stdout and stderr backed by three
different objects. `seed` writes two objects in a batch and sends the other
in multiple ByteStream frames. It writes and reads an initial action result,
then replaces it under the same action key and verifies the final record.

`action-hit` checks only the complete final `GetActionResult` reply for each
seeded record. It sends no client CAS requests and reports zero `verified_bytes`.
Run `verify` separately to establish that the referenced bytes are downloadable.
Use `action-miss` to require `NOT_FOUND` from the action lookup alone. The
command does not check whether any of its outputs still exist.

`verify` requires the exact final action, raw batch and stream bytes, a matching
nonzero range, completed upload sizes, and exact presence including rejection
of the file digest paired with the wrong size. `missing` requires the full
missing digest set, definitive `NOT_FOUND` for all reads and status probes,
and a missing action. `unavailable` requires `UNAVAILABLE` or server
`DEADLINE_EXCEEDED` for batch and stream writes and both action operations.
Successful capability requests bracket that phase to show the router stayed reachable.
`read-only` requires exact published action and payload bytes. Presence and
upload-status calls may return those retryable statuses during owner loss.
New writes must be refused, and the new action must fail with a retryable
status or `FAILED_PRECONDITION` for its unpublished output closure.

`owner-outage` requires retryable errors from FindMissingBlobs, GetActionResult,
and a changed UpdateActionResult under the original action key. All three
blob resubmissions must fail. BatchReadBlobs and each full ByteStream read
must fail without any payload bytes. QueryWriteStatus requires the original
publication and confirmation from all three owners. It must return a
retryable owner failure for each published blob during the outage and
`NOT_FOUND` for the unpublished companion stream upload.
For two records the receipt counts two refused action reads, two refused
action replacements, six refused blob writes, eight retryable presence
probes, and zero verified records or bytes. Run `missing` on the companion
range and `verify` on the original record range after strict owner reopen.

## Direct owner ledger

Use a single triple with sequential writes and three required acknowledgements.
Stop its third owner before `read-only`. The probe sends both batch items in
one request and attempts the streamed object after the batch refusal. The
first two owners may commit all three objects before the router refuses
publication. Run `owner-audit` directly on each of their gRPC ports to require
all of those bytes. Repeat it after a cold reopen to check persistence.

```sh
"$probe" owner-audit 19101 2147483648 2
"$probe" owner-audit 19102 2147483648 2
# The formerly stopped third owner is reachable again.
"$probe" missing 19103 2147483648 2
"$probe" missing 9093 2147483648 2
```

Use `owner-absent OWNER_PORT FIRST COUNT` to check the *other* disk of a
one-copy layout. It binds the owner's advertised identity and requires all
three blobs and the action record to be absent for every ID. A disconnect
or partial absence fails. Check the reported identity against the pin of
the expected disk. The report includes `missing_blobs` and `missing_actions`
and reports zero verified bytes.

`owner-audit` pins the standard owner's advertised replica identity on all
read requests. It requires exact presence, bytes in batch and full and ranged
ByteStream reads, and completed upload sizes. Every audited action lookup must
return `NOT_FOUND` on that owner. The success JSON includes `owner_identity`,
`verified_records`, `verified_blobs`, `verified_bytes` and `missing_actions`.
Those counts cover the supplied `first` and `count` at the selected `port`.
The action check covers the supplied fixture keys. A separate `missing`
invocation on the router establishes the catalog's publication result.

## Two-router races

`race ROUTER_PORT SECOND_PORT COUNT` requires two distinct loopback ports.
Use a fresh catalog for the race IDs. The probe checks that ranges starting
at 10000, 20000 and 30000 contain no published race blobs or shared actions
before writing. In each round the two routers concurrently publish their
disjoint records, then concurrently publish the same third record. They
use distinct ByteStream upload sessions. The third record supplies the
shared action key and its initial result. Both routers then overwrite that
key concurrently with different, fully published output closures.

Fresh observer connections on both routers check the final state after all
mutations have returned. Either overwrite can win, and both routers must
agree on the exact winning result. The probe validates the bytes, ranges,
presence and completed upload status of all acknowledged blobs, including
both candidate closures. A mixed batch with the same hash at two sizes
must return the exact object and the wrong-size miss independently.
Wrong-size action, stream and upload-status lookups must also miss.
Fresh client connections preserve the running routers and owner processes.

Each mutating RPC can retry at most two explicitly refused `ABORTED`
replies with a recognized catalog or metadata contention reason. Batch writes are singletons in race
mode. A timeout, transport failure or cancelled-body `ABORTED` fails
the probe. `contention_retries` counts replays. `router_winners` contains
the two observers' ordered sequences, first for `port` and then for
`second_port`. Each entry is `1` or `2` according to which router
submitted the exact winning result in that round. The two winner
counters report the same outcomes as totals across rounds.

The probe keeps at most one round of fixture payloads in memory. Each record
holds at most 211 KiB. A read-only round has two records and a race round has
three. Upload frames are at most 32 KiB, unary CAS decoding is capped at 512 KiB, and RPCs
and the full phase have explicit deadlines. A client-side timeout fails
the probe. Successful runs emit one `forge-quorum-probe-v1` JSON line.
`verified_bytes` counts distinct logical payload bytes per verified record.
`refused_first` is the range to audit using `missing` once service recovers.
These checks observe router-visible publication. A separate owner audit
establishes the physical replica contents after a partial or uncertain write.
