# Returning-owner byte receipt

The [four-guest smoke runner](../test/k3s/smoke.sh) adds a direct read
after routed verification passes and repair debt reaches zero. Run it
only in the disposable fixture described in the
[K3s recovery guide](K3S_REOPEN.md#four-guest-recovery).

The runner stops owner 3 and confirms that its retained PVC and reciprocal
Bound PV still have the recorded names and UIDs. A temporary Pod on
`forge-node4` mounts that PVC and opens the existing store in strict mode.
Inside the Pod, `guest-load verify 9092 0 48` reads the standalone owner
over loopback. It verifies the digest, status, encoding and exact bytes
of every fixture blob, including the 16 seeded during the outage. The
runner confirms the audit Pod UID and binding again after the read,
waits for its deletion, then restores owner 3 and checks full cluster
health at the original generation.

Successful runs add these lines before the existing terminal success
record. Each identity line has the Pod name, Pod UID, PVC name, PVC UID,
PV name and PV UID in that order.

| Prefix | Evidence |
| --- | --- |
| `owner-audit-stopped` | Owner 3 Pod absent, owner 3 binding retained. Uses the Pod UID recorded at rejoin. |
| `owner-audit-mount` | Audit Pod on the expected node with the same claim mounted at `/data`. |
| `owner-audit-workload` | Single `guest-load-v1` verify receipt for port 9092, first index 0, 48 blobs of 131,072 bytes, and three RPCs. |
| `owner-audit-restored` | Owner 3 has a new Pod UID on the same binding and full health has returned. |

The receipt establishes what the returning replica served after a
controlled stop and reopen. It does not attribute individual writes to
specific repair attempts or demonstrate durability across abrupt power
loss or physical host failure. The original routed verdict events are
preserved. A saved transcript with an older verdict alone does not
establish the additional direct-read evidence.

Each Kubernetes command and local verifier invocation has a deadline
and an OS file-size limit on its stdout and stderr captures. The
runner rejects stdout at 512 KiB and forwards at most 4 KiB of stderr
per call. It validates each routed and direct workload receipt with
`guest-k3s load MODE PORT FIRST COUNT` before recording it. On
failure the runner prints up to 2 KiB per retained diagnostic,
including the create command's stderr separately from the Ready wait.

The runner takes the audit Pod UID from the successful create
response. When creation fails or the response lacks a valid UID,
it leaves owner 3 stopped for operator inspection. A point-in-time
absence check cannot resolve a create request that might still commit.
For a confirmed create, the runner deletes only that UID using a
Kubernetes deletion precondition. It restores owner 3 only after
confirming the audit Pod is absent and the retained binding still
matches. If removal cannot be confirmed, resolve the outstanding
operation and check the retained binding before restoring the owner.

An earlier four-guest trial reached the audit stop record, then
received an audit Pod `NotFound` response during the Ready wait and
exited 1 before producing a direct-read receipt. The candidate runner
sends a standalone manifest body and starts the Ready wait only after
the create command returns a valid UID. The [candidate
replay](K3S_REOPEN.md#recorded-candidate-runs) accepted the four ordered
audit records, exact direct reads and terminal zero exit. That positive
run covers the confirmed-creation path. Recovery after an ambiguous
create or delete remains a separate fault trial.
