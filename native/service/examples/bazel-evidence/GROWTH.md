# Weighted-growth evidence for the Rust Bazel fixture

`growth.rs` validates observations collected by a runner. It uses the existing
`evidence::verify` for execution logs, output paths and expected bytes. It opens
no sockets and starts no child processes.

## Runner contract

| Input | Expected evidence |
| --- | --- |
| `Phase::verify` after each successful Bazel build | Six indexed outputs. Cold executes all six, the degraded edit executes only the admin bundle and index, and each of the four warm phases is entirely remote hits. Use fresh output bases and logs. |
| `Layout::verify_growth` with successful command output | `grow` reports at least two moved objects. `inspect-cluster` reports generation 2 and the three ordered triples with weights 1, 1, 2 and 16,384, 16,384, 32,768 buckets. |
| `Layout::verify_running` with a freshly observed registry | The initial six owners and router, no services while stopped for growth, all nine owners and router after growth or restart, and only owner 6 absent during degraded replay. Each live service announces its assigned loopback port. |
| `verify_replay_reads` with two pairs of metrics captures | Captures surround the first degraded warm phase on incoming owners 7 and 8. Require per-owner counter monotonicity, two ByteStream origins for validation, and enough additional origins or verified batch hits and bytes to cover both downloads. The counters describe aggregate activity. |
| `edited_outputs` with the verified cold and degraded-edit reports | Both edited artifacts have distinct digests absent from all six seeded outputs. Use their verified sizes and digests as the repair expectation. |
| `RepairInventory` started after owner 6 restarts | Poll the returning owner's own dashboard before the final warm build. Feed each requested path, HTTP status, bounded response body and monotonic reception time to the validator. A single completed inventory snapshot must contain both exact CAS rows. |

`RepairInventory::request` supplies the URL-encoded path and a request budget
of up to five seconds within the 15-second repair deadline. Follow
`NextPage` in the same attempt. On `Retry`, wait briefly before starting
again at the first page. The validator discards the attempt on HTTP 503,
on HTTP 410 after a cursor has been issued, or when a complete snapshot
lacks a required CAS row. It refuses snapshot changes, duplicate digests,
invalid cursors, wrong sizes, and other HTTP failures. It accepts at most
eight pages per attempt and 64 KiB per response. The HTTP reader must also
enforce the byte and time bounds while receiving the response.

The runner still owns the port reservations, startup and exit checks,
placement command exit status, deadlines and cleanup. It must refresh
process observations rather than reuse old addresses, and identify scrapes
by the owner that actually served them. Inventory establishes committed
metadata for the edited artifacts. Checking their payloads on the returning
owner requires direct reads.

## Offline tests

In a disposable checkout that contains these files, add an ephemeral example
that includes the two modules. This leaves the existing CLI untouched.

```sh
set -eu
mkdir native/service/examples/growth-module-test
trap 'rm -r -- native/service/examples/growth-module-test' EXIT
cat > native/service/examples/growth-module-test/main.rs <<'RS'
#[allow(dead_code)]
#[path = "../bazel-evidence/evidence.rs"]
mod evidence;
#[allow(dead_code)]
#[path = "../bazel-evidence/growth.rs"]
mod growth;
fn main() {}
RS
cargo test --offline --locked --manifest-path native/service/Cargo.toml --example growth-module-test
```

The tests use literal action evidence and synthetic metrics and inventory
pages. They exercise the validation cases from
[`test_growth.py`](../../../../test/bazel/test_growth.py). The
[existing Bazel growth replay](../../../../docs/BAZEL_GROWTH.md) still
provides the Linux wire and lifecycle verification.
