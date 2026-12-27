# Shared large ticket repair wire cost

Run the same release service and driver in a fresh private Linux guest for
each arm. Stage local etcd and etcdctl as in [shared large lookup](SHARED_LARGE.md).
Require only loopback, trusted local tools, procfs, and at least 1.5 GiB of
disposable scratch for the 16 MiB + 37 fixture. Start with one paired pilot
and repeat in both orders if both arms qualify. Keep binary hashes, output,
stderr and exit status for each arm.

```sh
proof=streamed # or compact
timeout -k 10s 200s "$release/examples/verify-load" "$release/forge-service" \
  --shared-large 16777253 "$ETCD" "$ETCDCTL" --isolated-loopback \
  --repair-proof "$proof" >"$out/report.jsonl" 2>"$out/stderr.log"
```

Use the candidate service binary in both arms. All owners and the measured
router enable owner-local verification in both arms. Only the compact arm
requests `FORGE_LARGE_REPAIR_VERIFY=1` on the measured router. The seeding
router uses the existing write path and has both flags off.

Seed one ByteStream object after reaping one owner and parking its exact
catalog relay port without a listener. Require acknowledged length, one
published object and one durable repair ticket. Stop the seeding router
before strictly reopening the original owner on its original address and
checking its pin and exact miss. Prove both survivor payloads directly.
The measured router starts against the same active CONFIG after the three
relays are reachable. It receives no foreground payload calls. The window
ends at confirmed debt zero and the repair completion counter, before the
direct readbacks and strict store reopen checks.

Expected clean payload traffic per peer for object length `B`:

| Peer | Streamed owner to router | Compact owner to router | Router to owner |
| --- | ---: | ---: | ---: |
| First survivor | B | B | Control traffic |
| Second survivor | B | Control and compact proof | Control traffic |
| Returning owner | B | Control and compact proofs | B |

The raw deltas count socket bytes forwarded in each direction and include
HTTP/2 framing, startup pin probes, and the miss. The model allows 128 KiB of
overhead per peer and expects one completion, zero reported failures and
zero transfer deferrals. A report needs a zero exit, a qualified
`repair-window` row, and a `complete` row with three direct and three strict
reopen proofs. A missing or duplicated payload wave, drift in placement, or
an incomplete audit makes the arm fail. Keep the failing evidence.

Elapsed time includes router startup, repair pacing and up to a polling
interval plus catalog status latency. Compare owner-to-router and
router-to-owner bytes separately. These bounds do not resolve individual
compact RPC counts, actual owner file reads, CPU hash work, filesystem
writes, or sustained repair throughput.
