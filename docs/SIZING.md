# Sizing a single Helm owner

Size the Linux owner against a representative build trace and the intended persistent volume. CPU and memory settings constrain the pod. The Forge byte, object and part quotas govern cache admission. The [operations guide](OPERATIONS.md) covers rollout, volume identity and rollback.

## Check a rendered candidate

From the repository root, render the same values you plan to deploy. Use the
[locked Cargo cache for the offline Helm tools](TOOLING.md#offline-helm-checks).
The resource checker reads only the supplied manifest and accepts maintenance
mode. It recognizes one direct owner at ordinal zero, including optional
inventory, ownership tracking or retention. Pass `-` to read standard input.

```bash
set -o pipefail
helm template build deploy/helm/forge-cache -f owner.yaml | \
  cargo run --locked --offline --manifest-path native/Cargo.toml --no-default-features \
    --example helm-check -- resources -
```

To compare the manifest with budgets from your workload and storage driver, pass the CPU and memory targets, verified PVC capacity and overhead allowance. The following values illustrate the syntax.

```bash
cargo run --locked --offline --manifest-path native/Cargo.toml --no-default-features \
  --example helm-check -- resources owner.rendered.yaml \
  --cpu-target 750m --memory-target 768Mi --pvc-capacity 8Gi --disk-overhead 2Gi
```

The command returns JSON with exact decimal strings for byte and millicore quantities. Comparisons use the parsed quantity before display rounding. An absent request or limit appears as `null`. A malformed or unsupported manifest exits 1 with a diagnostic. A request above its limit, an incompatible tracking part quota, or a claim capacity that cannot leave space beyond the byte quota exits 1 with JSON errors. Approximate allocation and user-supplied target comparisons appear as warnings and leave the exit status at 0. The checker performs no Kubernetes admission or volume discovery.

## CPU and memory

A CPU request participates in placement. A CPU limit caps CPU time and can throttle the owner during digest verification, decoding and readback. The chart defaults to a 250m request without a CPU limit. The runtime creates two Tokio worker threads and can run up to eight admitted blocking storage calls. Those counts describe concurrency. CPU demand depends on hashing, request mix, storage latency and the hardware. Use `--cpu-target` to compare the manifest against a CPU budget observed at the required latency and error rates. [Owner runtime and storage admission](../native/service/src/main.rs)

Memory requests affect placement and memory limits apply to the whole container. The rendered values precede policy and API defaulting. Confirm effective settings and account for the filesystem page cache charged to the memory cgroup alongside process RSS.

The checker reports the sum of selected allocation and receive-credit terms as a pressure estimate. Each term uses a source ceiling. Its sum can include overlapping buffers and omits allocations elsewhere in the process. Use a warning as a reason to run the intended pressure case. A configuration above the sum still needs measured headroom.

| Term | Basis |
| --- | --- |
| ByteStream payloads | Four active transfers share one pool for reads and writes. Each can buffer a complete 16 MiB object. The 16 waiting slots precede full payload allocation. [ByteStream buffering](../native/service/src/bytestream.rs) |
| Batch payloads | Eight admitted unary calls can each account for up to 3 MiB of decoded CAS payload in a valid request or read result. The same pool serves other unary calls. [Request limits](../native/service/src/main.rs) · [Unary admission](../native/service/src/incoming/admission.rs) |
| Unary decode messages | Eight unary slots times the 4 MiB configured CAS decode limit. This term scopes the largest configured unary decoder. It overlaps decoded batch payloads at different stages. [Tonic limits](../native/service/src/main.rs) |
| Connection receive windows | Sixteen connections times the 1 MiB HTTP/2 connection receive window. The 128 KiB per-stream window draws from that connection credit. These values express flow control credit. [Connection admission](../native/service/src/incoming.rs) · [Server windows](../native/service/src/main.rs) |
| redb cache | The database builder's 16 MiB configured cache. This is a cache setting. Additional redb allocations and transaction state need their own headroom. [Store initialization](../native/service/src/store.rs) |
| Tracking and retention fields | Tracking allows at most 262,144 configured parts. The model counts up to one 48-byte offset and extent per part. It adds 72 bytes per association and 36 bytes per distinct output count, limited by the edge, fanout and combined slot budgets. Retention adds a 32-byte queue key and a 32-byte digest plus one flag byte per possible resident. These widths exclude container overhead. [Extent representation](../native/service/src/store.rs) · [Audit ceiling](../native/service/src/store/audit.rs) · [Dependency representation](../native/service/src/store/dependencies.rs) · [Retention queue](../native/service/src/store/retention.rs) |

The standard owner with tracking and retention off reports 152 MiB of selected terms. This includes 16 MiB of receive credit. Encoded and retained responses, redb private pages, demand-loaded file pages, tracking tree nodes, audit scratch, allocator overhead, threads and the probe process can add memory. Sharing can reduce the live buffer count. Measure cgroup memory high water and CPU throttling during cold reopen, a near-full write workload with concurrent reads, and stalled clients. Include the inventory and retention modes you actually enable. Compare peak memory with both the request and limit and rerun after changing quotas or storage drivers. [Existing replay and fault fixtures](VERIFICATION.md#rust-reapi-service)

## Byte quota and PVC overhead

The configured byte quota covers the segment reservation plus live encoded action results. The reservation includes committed chunks, gaps and unpublished tails. Each stored CAS object or action consumes an object slot. Ordered references consume part slots, and each action uses one part. The effective maximum number of stored object and action entries together is the smaller of the object and part quotas. [Admission and observed capacity](CAPACITY.md)

For a generated claim, the checker compares the quota with its rendered PVC request. For a supplied claim, the actual capacity is unknown until you provide `--pvc-capacity`. When you provide a capacity for either claim type, the reported headroom uses that value. The generated template still has to leave space on its own. PVC requests and bound capacity can differ from the writable filesystem space available to the container.

The live index field estimate charges up to 72 fixed bytes per possible object or action entry. It also charges a 32-byte digest per possible ordered reference and a 44-byte key, offset and length per possible unique chunk row. This sums the fields at independent ceilings, so some combinations overstate live fields. It excludes live action payloads, which are already in the cache quota. With the chart defaults this estimate is 23.5 MiB. [Native index schemas](../native/service/src/store.rs)

redb pages, variable-width encoding, copy-on-write churn, snapshots, filesystem overhead and maintenance scratch can consume substantially more space than the estimate. Choose `--disk-overhead` from measurements on the target filesystem at the intended occupancy and churn. Avoid charging the same live action bytes twice inside that allowance. Verify actual allocated space, available space and the peak during retained snapshots and maintenance. Recheck the bound volume after expansion or reattachment. The chart's `storage.reserveMiB` expresses a minimum gap in the generated request. Its default 1 MiB preserves the positive-gap check. [Chart storage settings](../deploy/helm/forge-cache/values.yaml) · [Physical storage and fault checks](PRODUCTION.md#evidence-required-before-release)

Use `storage.minFreeMiB` for the separate runtime write brake. The chart accepts whole MiB and passes the setting as `FORGE_MIN_FREE_BYTES` to a compatible native image. The default zero keeps the brake disabled. Before a write turn, the owner samples filesystem availability for the segment and index and checks the threshold plus the charged input for each file. A low-space refusal returns `RESOURCE_EXHAUSTED` and leaves existing data in place. Sampling reserves no capacity. Filesystem overhead, concurrent writers and redb growth can still exhaust space after a sample.

The generated claim request and any supplied `--pvc-capacity` must each exceed the enabled brake. For an existing claim, Helm validates the setting's syntax and the offline checker uses a verified capacity when supplied. The checker publishes `limits.minimum_free_bytes` separately from nominal `pvc.headroom_bytes`. If the threshold meets or exceeds the nominal gap between the PVC size and byte quota, it warns that writes can stop earlier than the logical quota. This can be an intentional configuration. Compare the threshold with availability as seen by the owner on the mounted filesystem before relying on it. [Chart controls](../deploy/helm/forge-cache/values.yaml)

## Offline verification

```bash
cargo test --locked --offline --manifest-path native/Cargo.toml --no-default-features \
  --example helm-check
cargo run --locked --offline --manifest-path native/Cargo.toml --no-default-features \
  --example helm-check -- chart
```

The sizing fixtures cover exact quantity arithmetic, bounded tracking estimates, warning and refusal behavior, and both claim forms. The chart fixtures cover render behavior. The memory estimate and headroom arithmetic provide configuration evidence. Container resource pressure, filesystem behavior and capacity under sustained workload require separate measurement.
