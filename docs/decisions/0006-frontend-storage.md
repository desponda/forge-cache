# 0006. Frontend and storage roles

Accepted design. The [chart](../../deploy/helm/forge-cache/README.md) currently runs only the combined service on loopback.

## Decision

Ship one Rust product with a common configuration model, wire contracts, diagnostics and Helm chart. Small installations keep a single process and one volume. Split installations run independent frontend and storage pods from the same image. Neither mode requires an external cache service.

| Role | Owns | Kubernetes target |
| --- | --- | --- |
| Frontend | Client authentication, authorization, REAPI, admission limits, routing, request coalescing and an optional bounded RAM cache | Deployment behind a ClusterIP Service, no persistent volume |
| Storage | Chunking, verified reads, durable publication, action dependency checks, inventory revisions and recovery | The retained profile uses a StatefulSet with stable identity and one exclusive persistent volume per storage Pod. The disposable profile uses a Deployment with one exclusive disk-backed emptyDir per storage Pod. |

Start with multiple frontends and one storage owner in a single trust domain. Use a separate owner and volume for each domain. The default REAPI instance offers no tenant isolation. A frontend sends writes and presence checks to the owner and acknowledges only the owner's result. Use the same storage operations in combined mode without a loopback RPC. Keep action validation with the owner of the complete dependency set until cross-shard consistency is proven. A disconnected writer may have committed. Retry immutable writes by digest and never blindly replay an action replacement.

A Kubernetes Service can balance equivalent frontends. Balancing independent stores that way would send reads to nodes that have never seen the data. Add storage replicas only with versioned shard placement, fencing, verified transfer and the [replication contract](../PRODUCTION.md). Scaling frontend replicas alone adds neither durability nor storage capacity.

The [static cluster experiment](0007-sharded-mirrors.md) extends this design for trusted local processes. It retains a single mutable action authority and requires complete replica verification at publication. Distributed fencing and availability remain open.

## Disposable Deployment target

For the one-copy profile, the operator target is one
[`kubectl scale deployment/kiln-storage --replicas=19`](https://kubernetes.io/docs/reference/kubectl/generated/kubectl_scale/)
from eight owners. This changes desired replicas. A trusted enrollment
controller must separately verify the [Deployment](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/),
ReplicaSet and Pod identity, authorize first use, and prove the live store
pin and route from both edges and the admin executor. Pod name, IP and
Ready are insufficient. Hold incomplete, surplus, terminating or
ambiguous rosters. Preserve enrolled slots and choose tail slots from
the admitted set independently of list order. The rolling companion
appends one to eight owners per operation, with a 1,024-slot placement
limit. An 8→19 change therefore needs multiple verified appends.
Kubernetes capacity still needs qualification.
See [rolling growth](../OWNER_ROTATION.md#converge-in-one-invocation).

Keep one stable client Service in front of two serving edges. Keep their
control and placement roots durable, separately owned and independently
verified against the same head before promotion. Keep grant and
publication authority separate from disposable Pods and the frontend
Service. Storage Pods each use one local-disk-backed
[emptyDir](https://kubernetes.io/docs/reference/storage/volume-types/#emptydir)
with no per-Pod PVC. The default medium follows node backing and can
be network storage. Verify local disk backing for this profile. Budget
the volume, writable layers and logs through
[local ephemeral-storage accounting](https://kubernetes.io/docs/concepts/configuration/manage-resources-containers/#local-ephemeral-storage).
Set requests, limits and a volume size limit with headroom for metadata,
scratch and node pressure. The disposable target does not use memory-backed
emptyDir.

A container restart within the same Pod may strictly reopen the same
disk with the same Pod UID and pin. Pod replacement or disk loss loses
that copy. Admit a fresh UID and store pin through explicit fenced
replacement before reusing the slot. Surviving digests remain useful,
missing outputs rerun, and action hits require dependency reproof.
A scale-down request does not drain owners or authorize shrink.

The current chart still serves one combined replica. Split frontends,
cross-Pod identity and authenticated transport, automated enrollment and
replacement, storage scale and independent host loss gates remain open.
The command above describes the target workflow only.

## Loopback prototype

Run `forge-service DIR 9092` and, in another process, `forge-service frontend 9092 9093`. Point Bazel at `grpc://127.0.0.1:9093`. Use the same build for both processes. Configure inventory and storage limits only on the owner. A listening frontend connects lazily and can start while the owner is down.

The frontend admits four unary calls to the owner and four ByteStream transfers. Up to 16 transfers may wait for two seconds. One shared channel has eight queue slots and a two-second connect timeout. Owner calls time out after 25 seconds. For ByteStream reads a deadline task drops the upstream response and releases the transfer slot after 25 seconds from the start of the owner request, even if the client stops granting flow control credit. A resumed client can receive a prefix followed by DEADLINE_EXCEEDED. HTTP/2 can still retain encoded frames and connection slots. Uploads buffer up to 16 MiB each through clean EOF before sending 64 KiB frames and checking the committed size. The frontend never retries writes.

Hyper 1.13.1 can keep sending a unary request after the owner has replied. Four sequential 3 MiB batches rejected by a zero-window owner left four open streams and still allowed a fifth dispatch. The channel queue only limits calls waiting for dispatch. Share the existing unary permit with the request body and its DATA owners using the [same accounting as responses](0004-rust-reapi.md#transport-admission). This avoids a second queue and preserves the four-call limit even during cancellation. If the owner never grants credit or resets those streams, all four permits can remain occupied until channel retirement. ByteStream transfers retain separate admission.

ByteStream Read also sends one request message. A scripted owner returned a complete response without consuming the request and accepted a ninth dispatch with eight bodies still outstanding. Use the unary request wrapper with a separate eight-slot pool, matching the inbound Read limit. This preserves transfer capacity for writes and keeps the four unary slots available. Charge the client and retained request data independently of the response source. A blocked owner can exhaust this pool until it consumes requests, resets streams or disconnects.

A storage owner can reject an upload before accepting its body. HTTP/2 can still hold the request open after the RPC returns. The handler owns the buffered bytes and transfer slot together. The outbound body borrows them for one frame at a time through a weak reference. When the handler exits, the last in-progress frame can finish, but later polls cannot read more bytes. A frame already handed to the transport may still reach storage.

Bound these bodies separately to four per frontend. The upload permit follows the outbound body and each queued DATA slice through the same wrapper as unary requests, even after the source iterator ends. Otherwise abandoned requests could accumulate after releasing their transfer slots. If four bodies remain blocked, new uploads receive RESOURCE_EXHAUSTED until the transport drops a body, for example after a stream reset or disconnect. Reads can still use all four transfer slots. This does not guarantee progress when the shared owner connection itself is saturated.

The frontend checks outgoing request permits every three seconds. Start the clock at owner channel acquisition, after buffering any upload. A permit retained for 45 seconds exceeds the normal 25-second forwarding deadline. Retire the shared channel even when idle. A per-stream timeout alone cannot release HTTP/2 data left after an early response. Keep only weak permit references, pruning on insertion, so the history is bounded by four uploads, four unary calls and eight reads.

Each channel has its own registry of up to 16 live or draining loopback sockets. Each socket owns one additional descriptor for shutdown. Retire every socket on the affected channel and reject late registrations. Retry failed shutdowns on subsequent ticks, returning UNAVAILABLE on new dispatches until retirement completes. The next call creates a fresh channel after retirement. Old permits stay charged until their owners actually release them. This avoids reusing capacity while bytes remain queued. Unrelated calls on the same channel can fail, including a write that committed before the loss of its reply. The frontend never repeats a write. Reconcile an uncertain blob through QueryWriteStatus.

The frontend trusts the owner to verify content and forwards no caller credentials. It has no persistent state, retained hits, endpoint authentication or action leases. Use only on a trusted host. The [wire and Bazel checks](../VERIFICATION.md#rust-reapi-service) cover local forwarding and recovery. Cancelling four stalled reads releases all four transfer slots in the scripted owner test. A zero-window test verifies that unrelated readers regain capacity while the stalled streams remain open. A client can finish sending the request before cancelling. A lost reply then leaves the outcome unknown. Use QueryWriteStatus for a blob. Races after dispatch and during eviction still need coverage.

## Hot objects

Each frontend may cache any authorized shard's immutable bytes. Verify the complete digest and length before admission. Bound bytes, entries, in-flight fills, waiters and response buffers separately. Coalesce concurrent misses locally. A popular object can still cause one cold load per frontend. Measure skew and total origin traffic as frontend count increases.

Authorize each caller before joining a fill or serving a hit. Never cache mutable action results, missing responses or inventory as authoritative state. Keep completed reads out of the serving path until tests establish eviction and revocation semantics, including stale routes, cancellation, corruption and backend loss. Preserve the local store's corruption checks. A cache hit must cause no persistent recency update or payload refresh.

### Sharing singleton batch reads

Enable with `FORGE_SHARE_READS=1` on a frontend. The default is off. The [burst comparison](../VERIFICATION.md#frontend-read-bursts) showed lower owner traffic on repeated keys and extra CPU on distinct keys.

Before sending a singleton BatchReadBlobs request, yield once to runnable tasks. Requests already admitted for the same SHA-256 and size can then share one owner operation. Only the default instance, implicit or explicit SHA-256, no listed compressors and a valid digest within the batch limit qualify. The four unary permits bound participants. No timer delays an isolated read.

Close registration before sending the RPC. A request arriving after dispatch must observe any intervening write or eviction through its own owner lookup. Joining an outstanding miss after a completed upload would violate that rule. If the initiator drops, a waiting caller may start a fresh lookup. A completed error reaches the existing callers only. A weak registration cannot retain a response when the last participant drops.

Check one matching identity response and recompute SHA-256 over successful bytes before sharing. Followers use the same immutable data buffer, with independent gRPC encoding. Owner counters describe physical requests to the owner. No successful or negative response is retained for a future lookup.

## Interoperability

Use the [vendored REAPI schema](../../proto/build/bazel/remote/execution/v2/remote_execution.proto) as the external boundary. Test both directions independently. A successful Bazel build against Forge does not establish that another frontend can use Forge as its storage backend.

Negotiate by instance, API version, digest function, size limits and compression. A peer may require chunk mapping even for small objects. In REAPI 2.13 the split and splice flags refer to streaming GetChunkMapping and RegisterChunkMapping. Version 2.12 used unary SplitBlob and SpliceBlob. Never set capability flags to bypass negotiation. Implement and validate the advertised algorithm and parameters against independent vectors. Keep wire mappings separate from the local CDC layout. Verify the ordered reconstruction and bound mapping size, fanout and retained metadata. Test missing chunks, eviction and restart. External adapters must remain optional.

## Rollout gates

1. Run a two-process loopback test against a single owner. Check capabilities, CAS, ByteStream ranges, action outputs, errors and cancellation against direct access. Repeat with two frontends and count owner traffic. Deny a caller requesting the same digest during an authorized fill. Keep action outputs pinned through the frontend read or fail safely. Race eviction with cancellation and upstream loss to verify that pins are released.
2. Before cross-pod traffic, require authenticated encrypted transport, service identity and scoped authorization. Reject unauthenticated clients and direct storage bypass. Bound connection pools and deadlines. Check readiness with an authenticated backend operation and keep liveness independent of downstream outages.
3. Only then expose split mode in Helm. Validate separate selectors, profile-specific volume ownership, resource limits, network isolation, DNS changes, restart and rollback. Keep inventory on a restricted management path. Do not migrate existing volumes implicitly.
