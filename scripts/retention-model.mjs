// Independent oracle for retention_bench v1 and shared v2. Model physical blocks and
// logical request order without consulting store metadata or chunk digests.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';

const shared = process.argv[3] === 'shared';
assert.equal(process.argv.length, shared ? 4 : 3,
  'Usage: node scripts/retention-model.mjs PATH_TO_RETENTION_BENCH [shared]');
const block = shared ? 256 * 1024 : 4096;
const actions = shared ? [3, 1, 1, 3] : [1, 1, 1, 1];

// Each v1 object occupies one or two private blocks. In v2 four prefix
// blocks can have multiple owners. The private ranges are disjoint for IDs 0..39.
function blocks(id) {
  const parts = [id + 16];
  if (id % 2 === 0) parts.push(id + 64);
  if (shared) parts.unshift(id % 4);
  return parts;
}

const sequence = Array.from({ length: 12 }, (_, i) => i);
const cold = sequence.map(i => i + [0, 1, -1, 0][i % 4]);
const trace = {
  hot: cold.flatMap(i => [0, 1, 4 + i]),
  scan: [...sequence.map(i => i + 16), 0, 1],
  changed: cold.flatMap(i => [2, 3, 28 + i])
};
const trace_sha256 = createHash('sha256').update(Buffer.from(Object.values(trace).flat())).digest('hex');

assert.equal(trace_sha256, '45a66c1562c118516ce64cc32004e2ef6c6a6172510fa9fc13d1bf678252083e',
  'Change the workload version when changing the trace');

function model(policy) {
  // Each resident needs a private block. Even 16 v2 residents and eight
  // actions fit the object, reference and action byte limits.
  const slots = Array(shared ? 16 : 12).fill(null);
  const live = new Map();
  let clock = 0;
  const end = () => slots.findLastIndex(id => id !== null) + 1;
  const used = () => slots.filter(id => id !== null).length;
  const oldest = () => [...live.keys()].sort((a, b) => live.get(a).stamp - live.get(b).stamp)[0];

  // Tail space wins. Otherwise enumerate every possible start, measuring
  // its free suffix up to the next occupied block. Keep the earliest tie.
  function placement(size) {
    const tail = end();
    if (tail + size <= slots.length) return tail;
    let best = -1, longest = size - 1;
    for (let i = 0; i < tail; i++) {
      let n = 0;
      while (slots[i + n] === null) n++;
      if (n > longest) {
        best = i;
        longest = n;
      }
    }
    return best;
  }

  const phases = Object.entries(trace).map(([phase, ids]) => {
    const stats = {
      phase, requests: ids.length, hits: 0, hit_bytes: 0, admitted_bytes: 0,
      invalidations: 0, peak_hole_bytes: 0, fragmented_rejections: 0, evictions: 0, rotations: 0
    };
    if (shared) stats.new_chunk_bytes = 0;
    for (const id of ids) {
      const manifest = blocks(id);
      if (live.has(id)) {
        stats.hits++;
        stats.hit_bytes += manifest.length * block;
        live.get(id).visited = policy === 'second-chance';
      } else {
        for (;;) {
          // Evicting the last owner of a prefix can increase the next reservation.
          const missing = manifest.filter(part => !slots.includes(part));
          const start = placement(missing.length);
          if (start >= 0) {
            slots.splice(start, missing.length, ...missing);
            if (shared) stats.new_chunk_bytes += missing.length * block;
            break;
          }
          if (used() + missing.length <= slots.length) stats.fragmented_rejections++;
          let victim = oldest();
          while (live.get(victim).visited) {
            live.set(victim, { stamp: clock++, visited: false });
            stats.rotations++;
            victim = oldest();
          }
          stats.invalidations += actions[victim] ?? 0;
          stats.evictions++;
          live.delete(victim);
          // Derive reachability from all survivors instead of maintaining reference counts.
          const retained = new Set([...live.keys()].flatMap(blocks));
          for (const [i, part] of slots.entries()) {
            if (!retained.has(part)) slots[i] = null;
          }
        }
        live.set(id, { stamp: clock++, visited: false });
        stats.admitted_bytes += manifest.length * block;
      }
      stats.peak_hole_bytes = Math.max(stats.peak_hole_bytes, (end() - used()) * block);
    }
    return stats;
  });
  const residents = [...live.keys()].sort((a, b) => a - b);
  return { version: shared ? 2 : 1, policy, trace_sha256, phases, residents };
}

for (const policy of ['fifo', 'second-chance']) {
  const dir = mkdtempSync(join(tmpdir(), 'forge-retention-'));
  try {
    const result = execFileSync(resolve(process.argv[2]), [policy, dir, ...process.argv.slice(3)], {
      encoding: 'utf8', timeout: 60000, maxBuffer: 65536
    });
    const actual = JSON.parse(result);
    assert.deepEqual(actual, model(policy));
    console.log(JSON.stringify(actual));
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}
