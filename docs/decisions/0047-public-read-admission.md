# 0047. Keep public CAS reads bounded before decoding

## Decision

On standard one-copy routers, fixed edges and live edges, allow a brief wait for
ByteStream `Read` and CAS `BatchReadBlobs` before passing a request
to the decoder. An unqueued request still uses the immediate path.
Large edges with private spools, storage owners, record shards and
protected endpoints retain their own admission rules.

| Request | Active | Waiting | Behavior at the limit |
|---|---:|---:|---|
| ByteStream Read | 8 | 8 | ResourceExhausted |
| BatchReadBlobs | 3 | 13 | ResourceExhausted |
| Other shared unary calls | 5 plus idle batch slots | 0 | ResourceExhausted |

There are at most eight charged unary responses in total. Streaming
uploads and mapping registration retain separate transfer admission.
Batch calls use at most three of the four downstream unary slots, so
a read flood alone cannot take them all. Other traffic can still
saturate that downstream pool.

Only a waiting request acquires a queue slot. Its 50 ms limit starts
when it enters admission. The original ready service moves with the
request. Cancellation drops the waiter. On wakeup a second clock check
prevents dispatch after expiry even when a permit also became ready.
A full queue or elapsed wait rejects before body decode. Acquired
permits stay charged through response data slices retained by HTTP/2.

The 21 waiting streams can expose up to 2.625 MiB of initial receive
credit across connections at 128 KiB each. A connection has a separate
1 MiB window. Credit is not a bound on total memory. Account for
headers, open transports, active payloads and runtime state as well.

## Alternatives and consequences

An immediate refusal avoids queue residence but discards work in short
bursts. Giving all eight unary permits to a shared backlog let queued
batches take every release while uploads failed. Increasing active
response counts would raise the maximum retained payload. Keeping
the existing total and protecting five slots costs some low-concurrency
batch throughput in the [paired replay](../READ_PRESSURE.md).
Measure larger mixed workloads and stall an owner before treating this
split as suitable for sustained demand.
