# Automatic repair verification cost

`repair-cost-v1` compares automatic repair with `FORGE_LOCAL_VERIFY` unset and with `FORGE_LOCAL_VERIFY=1` on the same release binary. It starts a fresh authority and three standard owners for each trial. Two owners hold identical deterministic 4 MiB objects. The third owner starts with an empty store on its enrolled identity. Before starting the authority, the fixture seeds and rereads the exact durable repair queue for those objects. No foreground clients run during the repair interval.

## Reproduce

Run on Linux with `/proc`, four usable CPUs and pinned Cargo dependencies cached. Point `TMPDIR` at a private 2 GiB tmpfs with no competing workloads. Use the release `forge-service` revision that implements owner-local checks for automatic repair. Using a binary that ignores the setting for repair would compare two streamed trials.

```sh
cargo test --offline --locked --manifest-path native/service/Cargo.toml --example repair-cost
cargo build --offline --locked --release --manifest-path native/service/Cargo.toml --bin forge-service --example repair-cost
bench=native/service/target/release/examples/repair-cost
service=native/service/target/release/forge-service
"$bench" "$service" --isolated-loopback > /tmp/repair-cost.jsonl
```

Use `--isolated-loopback` only in a private VM or isolated Linux network namespace with `lo` as the sole interface and no unrelated loopback traffic. The driver checks the interface list and reports `null` when the counter source is unavailable or isolation was not requested. RX and TX count the same loopback traffic from different directions. Use one direction in comparisons.

The default runs five alternating pairs with 16 objects, or 64 MiB repaired, per trial. `--quick` runs one pair with four objects. Each owner has a 96 MiB logical quota. A trial needs up to 192 MiB of segment payload across the three owners, plus indexes. The run has a 60-second deadline, with up to 15 seconds to start the authority and observe a drained queue. Record the service revision, dirty state, host, toolchain, filesystem and workload fingerprint with the JSONL output.

## Read the report

The measured interval starts before launching the authority and ends at the first public `repair-status` response showing zero entries and bytes. The authority's readiness time is reported separately. The Unix-socket status probe introduces no loopback traffic and samples about once per second, so elapsed drain time is observation-limited. The loopback delta includes connection setup and framing. Client uploads, client reads and post-trial verification stay outside the repair interval. Authority CPU ticks include its startup and status sampling. Owner CPU ticks are deltas from the same window, reported per owner and in aggregate. CPU ticks use the Linux process accounting unit `USER_HZ`.

After the measurement the driver stops all processes, rereads the empty queue, and compares every copy on all three owners against the original bytes. The SHA-256 workload fingerprint binds the sorted repair keys and sizes. The test covers a single healthy triple draining one bounded page when one member starts without the fixture objects. Degraded repair retries, foreground latency, throughput across hosts and physical write measurements remain outside the profile.

## Local paired evidence

Rust 1.101.0 release build `a81b5639b1cb27c14957224b62264b5230005587` ran on an offline ARM64 Linux 7.3.9 VM with four vCPUs and a dedicated 2 GiB tmpfs. All five pairs drained the exact 16-entry queue and verified 48 copies per trial. The full workload fingerprint was `9ea476030f997647c37f9d8fc12a751b932cac4ff4f5457bca2d33f989d670dd`.

| Mode | Loopback RX median (range), bytes | Authority CPU median (range), ticks | Owner CPU sum median (range), ticks | Observed drain trials (ms) |
| --- | ---: | ---: | ---: | --- |
| Streamed | 270,018,249 (270,002,736–270,034,341) | 57 (53–58) | 120 (110–121) | 4280.6, 4281.9, 4287.7, 4272.1, 4281.9 |
| Owner-local | 135,022,376 (135,013,758–135,032,039) | 25 (24–26) | 113 (112–116) | 4288.5, 4282.0, 4282.4, 4271.2, 4284.5 |

Owner-local verification cut median RX by 50.0% and median authority CPU by 56.1%. Both modes reached zero on the fifth status sample in every full trial. These timings leave any change below the status polling interval unresolved.

An independent five-pair rerun on the same VM configuration measured
median RX of 270,035,208 versus 135,034,930 bytes and median authority
CPU of 59 versus 22 ticks. See [foreground pressure](REJOIN_PRESSURE.md#verification-mode-under-load)
for the latency comparison during paced uploads.
