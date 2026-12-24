import assert from 'node:assert/strict';
import { blob, withStore } from '../scripts/lib/native-store.mjs';

await withStore({ FORGE_INVENTORY_PORT: '0' }, ({ serve, frontend }) =>
  serve(owner => frontend(owner.port, front => checkBursts(owner, front, owner.inventory))));

// One frontend channel. Request latency ends at the RPC reply. Wall time includes verification.
async function checkBursts(owner, front, inventory) {
  let seed = 42;
  const fixtures = [4096, 1048576].map(size => Array.from({ length: 4 }, () => {
    const data = Buffer.alloc(size);
    for (let i = 0; i < size; i++) {
      seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
      data[i] = seed >>> 24;
    }
    return blob(data);
  }));
  for (const item of fixtures.flat()) await owner.put([item]);

  async function metrics() {
    const response = await fetch('http://' + inventory + '/metrics', {
      signal: AbortSignal.timeout(5000), redirect: 'error', headers: { connection: 'close' }
    });
    assert.equal(response.status, 200);
    const lines = (await response.text()).split('\n');
    return ['calls_total{outcome="ok"}', 'items_total{outcome="hit"}', 'verified_bytes_total'].map(key => {
      const prefix = 'forge_cache_batch_read_blobs_' + key + ' ';
      const line = lines.find(s => s.startsWith(prefix));
      assert.ok(line, prefix);
      const value = Number(line.slice(prefix.length));
      assert.ok(Number.isSafeInteger(value));
      return value;
    });
  }

  async function cell(set, same) {
    const size = set[0].data.length;
    async function run(item) {
      const body = { digests: [item.digest], digestFunction: 1 };
      const start = performance.now();
      const { responses } = await front.read(body);
      const elapsed = performance.now() - start;
      assert.equal(responses.length, 1);
      const [r] = responses;
      assert.equal(r.status?.code ?? 0, 0);
      assert.equal(r.compressor, 0);
      assert.deepEqual(r.digest, item.digest);
      assert.ok(item.data.equals(r.data));
      return elapsed;
    }
    const burst = j => Promise.all([0, 1, 2, 3].map(k => run(set[(j + (same ? 0 : k)) % 4])));
    for (let j = 0; j < 4; j++) await burst(j);
    const samples = [], before = await metrics(), start = performance.now();
    for (let j = 0; j < 32; j++) samples.push(...await burst(j));
    const elapsed = performance.now() - start;
    const [calls, hits, bytes] = (await metrics()).map((value, i) => value - before[i]);
    assert.deepEqual([hits, bytes], [calls, calls * size]);
    assert.ok(calls >= 32 && calls <= 128);
    if (!same) assert.equal(calls, 128);
    samples.sort((a, b) => a - b);
    const pct = p => samples[Math.ceil(samples.length * p) - 1];
    return { mode: same ? 'same' : 'distinct', size, n: samples.length, elapsed,
      p50: pct(.5), p95: pct(.95), p99: pct(.99), calls, hits, bytes };
  }
  const cells = [];
  for (const [i, set] of fixtures.entries()) {
    for (const same of i ? [false, true] : [true, false]) cells.push(await cell(set, same));
  }
  console.log(JSON.stringify({ shareReads: process.env.FORGE_SHARE_READS ?? '0', workload: 'frontend-bursts-v1', node: process.version, seed: 42, timeUnit: 'ms', cells }));
}
