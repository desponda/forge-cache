// Independent oracle for retention_bench v1. Model physical blocks and
// logical request order without consulting store metadata or chunk digests.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';

const block = 4096;
const width = id => id % 2 === 0 ? 2 : 1;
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
  const slots = Array(12).fill(null);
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
    for (const id of ids) {
      const size = width(id);
      if (live.has(id)) {
        stats.hits++;
        stats.hit_bytes += size * block;
        live.get(id).visited = policy === 'second-chance';
      } else {
        let start;
        while ((start = placement(size)) < 0) {
          if (used() + size <= slots.length) stats.fragmented_rejections++;
          let victim = oldest();
          while (live.get(victim).visited) {
            live.set(victim, { stamp: clock++, visited: false });
            stats.rotations++;
            victim = oldest();
          }
          if (victim < 4) stats.invalidations++;
          stats.evictions++;
          live.delete(victim);
          slots.fill(null, slots.indexOf(victim), slots.lastIndexOf(victim) + 1);
        }
        slots.fill(id, start, start + size);
        live.set(id, { stamp: clock++, visited: false });
        stats.admitted_bytes += size * block;
      }
      stats.peak_hole_bytes = Math.max(stats.peak_hole_bytes, (end() - used()) * block);
    }
    return stats;
  });
  const residents = [...live.keys()].sort((a, b) => a - b);
  return { version: 1, policy, trace_sha256, phases, residents };
}

assert.equal(process.argv.length, 3, 'Usage: node scripts/retention-model.mjs PATH_TO_RETENTION_BENCH');
for (const policy of ['fifo', 'second-chance']) {
  const dir = mkdtempSync(join(tmpdir(), 'forge-retention-'));
  try {
    const result = execFileSync(resolve(process.argv[2]), [policy, dir], {
      encoding: 'utf8', timeout: 60000, maxBuffer: 65536
    });
    const actual = JSON.parse(result);
    assert.deepEqual(actual, model(policy));
    console.log(JSON.stringify(actual));
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}
