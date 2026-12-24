// v1. One loopback CAS channel, one sequential writer and N closed-loop readers.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { hrtime } from 'node:process';
import { ActionResult, blob, digest, withStore } from './lib/native-store.mjs';

const now = hrtime.bigint;
process.env.no_grpc_proxy = '127.0.0.1';
const count = process.argv.length === 4 ? process.argv.pop() : '1';
assert.equal(process.argv.length, 3, 'Expected PATH_TO_BINARY [trials]');
assert.match(count, /^(?:[1-9]|1[0-2])$/, 'Expected 1..12 trials');

const block = 256 * 1024;
const files = Array.from({ length: 72 }, (_, i) =>
  blob(Buffer.concat([Buffer.alloc(block), Buffer.alloc(block, i + 1)])));
const pinned = files[0];
const actionDigest = digest(Buffer.from('compile'));
const actionResult = { outputFiles: [{ path: 'out.o', digest: pinned.digest }] };
const encoded = ActionResult.serialize(actionResult);
const capacity = 9 * block + encoded.length;

async function readPinned({ read }) {
  const { responses } = await read({ digests: [pinned.digest] });
  assert.equal(responses.length, 1);
  const [item] = responses;
  assert.deepEqual(item.digest, pinned.digest);
  assert.equal(item.status?.code ?? 0, 0);
  assert.equal(item.compressor, 0);
  assert.ok(item.data.equals(pinned.data));
}

// Only the pinned object is read. Moving it back cannot change the relative
// order of the seven unpinned residents. Stay below the batch byte limit.
async function audit({ verify, get }) {
  await verify([pinned, ...files.slice(-3)]);
  await verify(files.slice(-7, -3));
  for (let i = 1; i < 65; i += 4) await verify([], files.slice(i, i + 4));
  assert.deepEqual(await get({ actionDigest }), ActionResult.deserialize(encoded));
}

async function counters(address, policy) {
  const response = await fetch('http://' + address + '/metrics', {
    signal: AbortSignal.timeout(5000), redirect: 'error'
  });
  assert.equal(response.status, 200);
  const lines = (await response.text()).split('\n');
  const metrics = {};
  for (const field of ['stored', 'tail', 'gap', 'full', 'invalid', 'inspections', 'candidates', 'rotations']) {
    const name = ['inspections', 'candidates', 'rotations'].includes(field)
      ? field + '_total' : 'items_total{outcome="' + field + '"}';
    const prefix = 'forge_cache_retention_' + name + ' ';
    const matches = lines.filter(line => line.startsWith(prefix));
    assert.equal(matches.length, 1, name);
    const value = matches[0].slice(prefix.length);
    assert.match(value, /^\d+$/);
    metrics[field] = Number(value);
  }
  assert.equal(metrics.stored, 8);
  assert.equal(metrics.tail + metrics.gap, 64);
  assert.equal(metrics.full + metrics.invalid, 0);
  // The pin crosses the queue head on replacements 1, 8, ..., 64.
  assert.equal(metrics.inspections, 74);
  assert.equal(metrics.candidates + metrics.rotations, metrics.inspections);
  assert.ok(metrics.rotations <= 10);
  if (policy === 'fifo') assert.equal(metrics.rotations, 0);
  return metrics;
}

function peakRss(pid) {
  if (process.platform !== 'linux') return null;
  try {
    const status = readFileSync('/proc/' + pid + '/status', 'utf8');
    const match = status.match(/^VmHWM:\s+(\d+) kB$/m);
    return match ? Number(match[1]) : null;
  } catch (error) {
    if (['ENOENT', 'EACCES', 'EPERM'].includes(error.code)) return null;
    throw error;
  }
}

function summarize(samples, elapsed) {
  const n = samples.length;
  const sorted = samples.toSorted((a, b) => a - b);
  const rank = p => sorted[Math.ceil(n * p / 100) - 1] ?? null;
  return {
    n, p50_ns: rank(50), p95_ns: rank(95), p99_ns: rank(99), max_ns: rank(100),
    insufficient: n < 100, ops_per_second: n * 1e9 / elapsed, samples_ns: samples
  };
}

async function measure(owner, readers) {
  const writes = [], reads = [];
  const progress = Array(readers).fill(0);
  let finished = false;
  async function reader(i) {
    while (!finished) {
      const start = now();
      await readPinned(owner);
      // Always verify the last in-flight reply, excluding it from the window.
      if (finished) return;
      const elapsed = Number(now() - start);
      assert.ok(reads.length < 16384, 'read sample budget exceeded');
      reads.push(elapsed);
      if (writes.length > 0) progress[i]++;
    }
  }
  async function writer() {
    try {
      for (let i = 8; i < files.length; i++) {
        const start = now();
        await owner.put([files[i]]);
        writes.push(Number(now() - start));
      }
      return now();
    } finally {
      finished = true;
    }
  }
  await Promise.all(progress.map(() => readPinned(owner)));
  const start = now();
  const [end] = await Promise.all([writer(), ...progress.map((_, i) => reader(i))]);
  const elapsed = Number(end - start);
  return { elapsed_ns: elapsed, write: summarize(writes, elapsed), read: summarize(reads, elapsed), progress };
}

async function run(trial, policy, readers) {
  const limits = {
    FORGE_RETENTION: policy, FORGE_MAX_BYTES: String(capacity),
    FORGE_MAX_OBJECTS: '16', FORGE_MAX_PARTS: '32',
    FORGE_INVENTORY_PORT: '0', FORGE_TRACK_OWNERS: undefined
  };
  await withStore(limits, async ({ serve }) => {
    let measured, metrics, peak;
    await serve(async owner => {
      for (const item of files.slice(0, 8)) await owner.put([item]);
      await owner.update({ actionDigest, actionResult });
      measured = await measure(owner, readers);
      peak = peakRss(owner.pid);
      metrics = await counters(owner.inventory, policy);
      await audit(owner);
    });
    await serve(audit);
    console.log(JSON.stringify({
      version: 1, trial, policy, readers, block_bytes: block, blob_bytes: pinned.data.length,
      action_bytes: encoded.length, capacity_bytes: capacity, ...measured,
      peak_rss_kib: peak, metrics, verified_reopen: true
    }));
  });
}

for (let trial = 1; trial <= Number(count); trial++) {
  const order = ['fifo', 'second-chance'];
  if (trial % 2 === 0) order.reverse();
  for (const policy of order) await run(trial, policy, 1);
  for (const policy of order.reverse()) await run(trial, policy, 4);
}
