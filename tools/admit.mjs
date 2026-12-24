// Internal client for scripts/admit.py. Use the repository's pinned gRPC dependencies.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';

const [port, pid, ticks] = process.argv.slice(2, 5).map(Number);
const sequence = process.argv[5];
const concurrent = /^lanes=[0148]$/.test(sequence);
const lanes = concurrent ? Number(sequence.slice(6)) : 0;
assert.ok(process.argv.length === 6 && (concurrent || ['1,16', '16,1', '0'].includes(sequence))
  && [port, pid, ticks].every(n => Number.isSafeInteger(n) && n > 0) && port <= 65535,
'Usage: node tools/admit.mjs PORT SERVER_PID CLK_TCK 1,16|16,1|0|lanes=N');
const order = concurrent ? [1] : sequence.split(',').map(Number);
const tickMs = 1000 / ticks;
const definitions = loader.loadSync('build/bazel/remote/execution/v2/remote_execution.proto', {
  includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true
});
const { ContentAddressableStorage } = grpc.loadPackageDefinition(definitions).build.bazel.remote.execution.v2;
const seed = 42, bytes = 60 * 1024;
const sha = data => createHash('sha256').update(data).digest('hex');
let state = seed;
const blobs = Array.from({ length: concurrent ? 576 : 144 + 16 * 136 }, () => {
  const data = Buffer.alloc(bytes);
  for (let i = 0; i < bytes; i++) {
    state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
    data[i] = state >>> 24;
  }
  return { data, digest: { hash: sha(data), sizeBytes: String(bytes) } };
});
const keys = blobs.map(b => b.digest.hash);
const requestHash = sha(keys.join(''));
assert.equal(new Set(keys).size, blobs.length);
const groups = new Map([[1, blobs.slice(0, 144)], [16, blobs.slice(144)]]);

function server() {
  const fields = readFileSync('/proc/' + pid + '/stat', 'utf8').split(') ').at(-1).split(' ');
  const status = readFileSync('/proc/' + pid + '/status', 'utf8');
  return {
    user: Number(fields[11]), sys: Number(fields[12]),
    rss: Number(/^VmRSS:\s+(\d+)/m.exec(status)[1]),
    peak: Number(/^VmHWM:\s+(\d+)/m.exec(status)[1])
  };
}

const cas = new ContentAddressableStorage('127.0.0.1:' + port,
  grpc.credentials.createInsecure(), { 'grpc.enable_retries': 0 });
const update = promisify(cas.batchUpdateBlobs.bind(cas));
const read = promisify(cas.batchReadBlobs.bind(cas));

async function rpc(items, put) {
  const method = put ? update : read;
  const body = put ? { requests: items } : { digests: items.map(b => b.digest) };
  const start = performance.now();
  const { responses } = await method(body, { deadline: Date.now() + 10000 });
  const ms = performance.now() - start;
  assert.equal(responses.length, items.length);
  const expected = new Map(items.map(b => [b.digest.hash, b]));
  for (const row of responses) {
    const item = expected.get(row.digest.hash);
    assert.ok(item, 'unexpected or duplicate digest');
    expected.delete(row.digest.hash);
    assert.deepEqual(row.digest, item.digest);
    assert.equal(row.status?.code ?? 0, grpc.status.OK);
    if (!put) {
      assert.equal(row.compressor, 0);
      assert.equal(sha(row.data), item.digest.hash);
      assert.ok(row.data.equals(item.data));
    }
  }
  return ms;
}

async function measure(width, put) {
  const source = concurrent ? blobs : put ? groups.get(width) : blobs.slice(0, 64);
  const warm = concurrent ? 64 : put ? (width === 16 ? 8 : 16) : 32;
  const n = concurrent || !put ? 512 : 128;
  const run = i => {
    const pos = i * width % source.length;
    return rpc(source.slice(pos, pos + width), put);
  };
  // One channel, one outstanding singleton per lane, fixed input partition.
  async function phase(offset, count) {
    const times = new Array(count);
    await Promise.all(Array.from({ length: lanes }, async (_, lane) => {
      for (let i = lane; i < count; i += lanes) times[i] = await run(offset + i);
    }));
    return times;
  }
  if (concurrent) await phase(0, warm);
  else for (let i = 0; i < warm; i++) await run(i);
  let samples = [];
  const before = server(), cpu = process.cpuUsage(), start = performance.now();
  if (concurrent) samples = await phase(warm, n);
  else for (let i = 0; i < n; i++) samples.push(await run(warm + i));
  const elapsedMs = performance.now() - start, client = process.cpuUsage(cpu), after = server();
  const extra = concurrent ? {
    samplesMs: samples.map(ms => Number(ms.toFixed(6))),
    serverCpuUsPerPut: 1000 * (after.user - before.user + after.sys - before.sys) * tickMs / n
  } : {};
  samples.sort((a, b) => a - b);
  const q = p => Number(samples[Math.ceil(n * p) - 1].toFixed(4));
  return {
    op: put ? 'put' : 'hot', width, warm, n, errors: 0, elapsedMs,
    rps: n * 1000 / elapsedMs, blobsPerSec: n * width * 1000 / elapsedMs,
    p50Ms: q(0.50), p95Ms: q(0.95), p99Ms: q(0.99),
    userMs: (after.user - before.user) * tickMs, systemMs: (after.sys - before.sys) * tickMs,
    clientCpuMs: (client.user + client.system) / 1000,
    rssBeforeKiB: before.rss, rssAfterKiB: after.rss, lifetimePeakKiB: after.peak, ...extra
  };
}

try {
  const cells = [];
  if (sequence === '0' || sequence === 'lanes=0') {
    // Verify every object after a fresh process reopens the same store.
    for (let i = 0; i < blobs.length; i += 16) await rpc(blobs.slice(i, i + 16), false);
  } else if (concurrent) {
    cells.push(await measure(1, true));
  } else {
    for (const width of order) cells.push(await measure(width, true));
    cells.push(await measure(1, false));
  }
  console.log(JSON.stringify({ seed, bytes, blobs: blobs.length, node: process.version,
    ...(concurrent ? { lanes } : { order }), tickMs, requestHash, cells }));
} finally {
  cas.close();
}
