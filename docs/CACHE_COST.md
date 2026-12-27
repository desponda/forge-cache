# Compare cache costs

Use [weighted execution-log coverage](CACHE_DIAGNOSIS.md#weight-remote-hits-by-reference-execution-time)
to see which recorded local execution time corresponds to remote hits.
Collect billing and worker cost inputs separately.

Run the `economics` command offline with `FORGE_*` settings unset. It
reads the supplied measurement files without opening a store or starting
a listener. If your owner directory is named `economics`, start the
service with `./economics` or an absolute directory path to distinguish
it from the command.

The report keeps actual spend separate from estimated compute avoided.
An operator supplies both. A cache hit alone cannot establish how much
work an action would have consumed.

Use one JSON file per measurement window. Use integer Unix seconds with
an inclusive start and an exclusive end. Record actual cache and worker
spend in integer millionths of one currency unit, including failed attempts
during the window. Cache and worker spend cover separate charges.
Repair and location costs, when known, are separate parts of the cache
total. Count each charge once.

The example below uses synthetic inputs. Save it as `baseline.json`.

```json
{
  "schema": "forge-economics-input-v1",
  "window": {"start_unix_seconds": 1200, "end_unix_seconds": 4800},
  "scope": {
    "corpus_id": "builds-2026-01",
    "client_profile": "bazel-7.6.1-jobs-4",
    "acknowledgements": 2
  },
  "currency": "USD",
  "successful_builds": 8,
  "failed_attempts": 2,
  "spend_micros": {
    "cache_total": 2000000,
    "worker_total": 10000000,
    "cache_repair": 400000,
    "cache_location": 100000
  },
  "bytes": {
    "logical_ingest": 1024,
    "unique_ingest": 256,
    "replicated_payload": 768,
    "device_written": 1536,
    "local_traffic": 1200,
    "cross_zone_traffic": null
  },
  "avoided_compute": {
    "estimated_micros": 5000000,
    "covered_successful_builds": 4
  }
}
```

Each file is limited to 16 KiB. Use `null` or omit individual spend or byte
counters that were unavailable. Use zero for a measured zero. For example,
with uninstrumented cross-zone traffic, both total traffic and cross-zone
share are unknown. A missing cache or worker total makes actual combined
cost unknown. Avoided compute is optional and reports only the successful
builds covered by that estimate.

`logical_ingest` counts accepted bytes before deduplication. `device_written` is a
measured byte count from the devices in the window's accounting scope.
The ratio `device_written_per_logical` reports device bytes written per
logical byte ingested. Follow [the device measurement procedure](MEASURING_WRITES.md)
and count each acknowledged input once. `unique_ingest` counts distinct
bytes admitted after deduplication. `replicated_payload` counts payload
bytes across all copies including the first. These measurements describe
the interval. They do not measure how much storage remains occupied.

To try the comparison, copy the synthetic input to `candidate.json`. Set
the start to 4800 and the end to 8400 to match the 3600-second baseline.
Use 9 successful builds, 3 failed attempts, 1,800,000 cache micros and
10,800,000 worker micros. Keep the other fields unchanged.

```sh
forge-service economics baseline.json
forge-service economics compare baseline.json candidate.json --json
forge-service economics baseline.json --html > baseline.html
forge-service economics compare baseline.json candidate.json --html > comparison.html
```

Open either HTML file locally to review actual spend per successful build,
device writes per accepted byte, build outcomes, and estimate coverage.
The standalone page includes its own styles and runs offline. Unknown
counters are labeled explicitly. The HTML headline rounds currency to the nearest
millionth and labels positive amounts below one millionth. Detail rows
and the text report round rates to three decimal places in their stated
units. The comparison shows the exact signed cost delta.

For a comparison, use a corpus ID and client profile that identify the
inputs and client settings you tested for equivalence. Include client
version and concurrency in the profile, plus the acknowledgement count
in its separate field. Both windows must agree exactly on these three
fields, currency, and elapsed seconds. Start times may differ.
Standalone reports can omit the scope. Matching identifiers are an
operator assertion of equivalence. Record the tested
revisions, hardware, placement, workload phases and counter coverage with
the original input files. Compare actual spend over the whole window and
keep counts for all successful builds and failed attempts.

In the example the baseline costs 1,500,000 micros per successful build and the candidate costs 1,400,000. The comparison
reports a candidate-minus-baseline difference of −100,000 micros per
successful build. Each side keeps its measured coverage and actual spend.
The text report rounds each window's per-build cost to three decimal
places in micros. JSON reports exact ratios. The delta uses decimal
strings for its signed numerator and positive denominator, such as
`{"numerator":"-100000","denominator":"1"}`. A missing actual total or
zero successful builds in either window yields `null` for the delta.

## Compare device work with spend per successful build

Use the [Linux device I/O capture](DEVICE_IO.md) for the same window as the
spend and build outcomes. Match devices, storage layer, concurrency,
workload phases and drain policy between arms. Keep failed attempts, retries
and their costs in the window. With matching coverage, compare read and
write completions, bytes and flushes per successful build. Report completed
data IOPS alongside RPC p99, upload queue time and refusals to see whether
the same load takes more service time or waits longer.

For the [12-build disposable-owner drill](BAZEL_DEVICE_IO.md), use the
verified `build-io` report to break down the observed guest device activity:

- `owners`, `stable` and `phases` cover the before/after windows around
  Bazel. Keep the shared stable disk separate from the owner disks.
- `observed` spans each device's first before sample through its final
  after sample. `between` sums the gaps from one after sample to the next
  before sample on that device. The same breakdown is available per slot.
  The observed totals already include the between-build activity. The
  withdrawn slot has only two observed builds, and its later I/O is unknown.
- Per-role data operations divide by the 12 successful builds. Per-slot
  operations divide by that slot's observed build count. Busy fraction and
  mean in-flight I/O divide by summed device time in the selected scope.
  A zero denominator leaves the ratio unknown. Compare these averages
  with client latency and refusal counts at the same offered load.

Recovery, background activity and delayed writeback can contribute both
during and between builds. Activity before the first sample or after the
last is outside the observed span. Pair these device observations with
separately collected actual spend over a matched accounting window. Use
billed usage and charges for cost comparisons.
