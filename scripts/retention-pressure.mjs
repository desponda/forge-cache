// v1. Four singleton BatchUpdateBlobs RPCs per wave on one loopback channel.
import assert from 'node:assert/strict';
import grpc from '@grpc/grpc-js';
import { ActionResult, blob, digest, withStore } from './lib/native-store.mjs';

process.env.no_grpc_proxy = '127.0.0.1';
const trials = process.argv.length === 4 ? process.argv.pop() : '1';
assert.equal(process.argv.length, 3, 'Expected PATH_TO_BINARY [trials]');
assert.match(trials, /^(?:[1-9]|1[0-2])$/, 'Expected 1..12 trials');

const now = process.hrtime.bigint;
const block = 256 * 1024;
const files = Array.from({ length: 136 }, (_, i) =>
  blob(Buffer.concat([Buffer.alloc(block), Buffer.alloc(block, i + 1)])));
const actionDigest = digest(Buffer.from('compile'));
const actionResult = { outputFiles: [{ path: 'out.o', digest: files[0].digest }] };
const encoded = ActionResult.serialize(actionResult);
const { OK, NOT_FOUND, RESOURCE_EXHAUSTED } = grpc.status;

async function measure({ batchUpdate }) {
  const results = [];
  const start = now();
  for (let i = 8; i < files.length; i += 4) {
    results.push(...await Promise.all(files.slice(i, i + 4).map(async item => {
      const sent = now();
      const { responses } = await batchUpdate({ requests: [item] });
      const ns = Number(now() - sent);
      assert.equal(responses.length, 1);
      const [reply] = responses;
      assert.deepEqual(reply.digest, item.digest);
      const status = reply.status?.code ?? OK;
      assert.ok(status === OK || status === RESOURCE_EXHAUSTED);
      return { ok: status === OK, ns };
    })));
  }
  const elapsed_ns = Number(now() - start);
  const succeeded = results.filter(r => r.ok).length;
  const sorted = results.map(r => r.ns).sort((a, b) => a - b);
  const rank = p => sorted[Math.ceil(sorted.length * p / 100) - 1];
  return {
    elapsed_ns, succeeded, rejected: results.length - succeeded,
    successes_per_second: succeeded * 1e9 / elapsed_ns,
    p50_ns: rank(50), p95_ns: rank(95), p99_ns: rank(99), results
  };
}

// RPC completion order within a wave need not reflect commit order. FIFO
// determines the wave of every survivor, but can split one boundary wave.
async function audit({ read, get }, results, pressure) {
  const eligible = [], hits = [];
  for (let i = 0; i < files.length; i += 4) {
    const batch = files.slice(i, i + 4);
    const { responses } = await read({ digests: batch.map(item => item.digest) });
    assert.equal(responses.length, batch.length);
    for (const [j, reply] of responses.entries()) {
      const index = i + j;
      assert.deepEqual(reply.digest, batch[j].digest);
      assert.equal(reply.compressor, 0);
      const ok = index < 8 || results[index - 8].ok;
      if (ok && index !== 0) eligible.push(index);
      if ((reply.status?.code ?? OK) === OK) {
        assert.ok(ok, 'refused key became readable');
        assert.ok(reply.data.equals(batch[j].data));
        hits.push(index);
      } else {
        assert.equal(reply.status.code, NOT_FOUND);
        assert.equal(reply.data.length, 0);
      }
    }
  }
  const wave = index => index < 8 ? index : 8 + Math.floor((index - 8) / 4);
  assert.deepEqual(hits.map(wave), [0, ...(pressure ? eligible.slice(-7) : eligible).map(wave)]);
  assert.deepEqual(await get({ actionDigest }), ActionResult.deserialize(encoded));
  return hits;
}

async function counters(address, pressure, measured) {
  const response = await fetch('http://' + address + '/metrics', {
    signal: AbortSignal.timeout(5000), redirect: 'error'
  });
  assert.equal(response.status, 200);
  const metrics = {};
  for (const line of (await response.text()).split('\n')) {
    const match = line.match(/^forge_cache_retention_(?:items_total\{outcome="(\w+)"\}|(\w+)_total) (\d+)$/);
    if (!match) continue;
    const key = match[1] ?? match[2];
    assert.ok(!Object.hasOwn(metrics, key));
    metrics[key] = Number(match[3]);
  }
  const replacements = pressure ? measured.succeeded : 0;
  assert.equal(metrics.stored, pressure ? 8 : files.length);
  assert.equal(metrics.tail + metrics.gap, replacements);
  assert.equal(metrics.full, measured.rejected);
  assert.equal(metrics.invalid, 0);
  assert.equal(metrics.rotations, 0);
  assert.equal(metrics.inspections, metrics.candidates);
  assert.ok(metrics.candidates >= replacements && metrics.candidates <= 4 * measured.results.length);
  return metrics;
}

async function run(trial, pressure) {
  const capacity = (pressure ? 9 : 137) * block + encoded.length;
  const limits = {
    FORGE_RETENTION: 'fifo', FORGE_MAX_BYTES: String(capacity),
    FORGE_MAX_OBJECTS: '256', FORGE_MAX_PARTS: '512',
    FORGE_INVENTORY_PORT: '0', FORGE_TRACK_OWNERS: undefined
  };
  await withStore(limits, async ({ serve }) => {
    let measured, metrics, hits;
    await serve(async owner => {
      for (const file of files.slice(0, 8)) await owner.put([file]);
      await owner.update({ actionDigest, actionResult });
      measured = await measure(owner);
      if (!pressure) assert.equal(measured.rejected, 0);
      metrics = await counters(owner.inventory, pressure, measured);
      hits = await audit(owner, measured.results, pressure);
    });
    await serve(async owner => assert.deepEqual(await audit(owner, measured.results, pressure), hits));
    console.log(JSON.stringify({
      version: 1, trial, mode: pressure ? 'pressure' : 'append', writers: 4,
      capacity_bytes: capacity, ...measured, metrics, survivor_indices: hits, verified_reopen: true
    }));
  });
}

for (let trial = 1; trial <= Number(trials); trial++) {
  await run(trial, trial % 2 === 1);
  await run(trial, trial % 2 === 0);
}
