// Independent oracle for retention_bench v1–v5. Model physical blocks and
// logical request order without consulting store metadata or chunk digests.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';

const version = [undefined, 'shared', 'tracked', 'joined', 'volatile'].indexOf(process.argv[3]) + 1;
const tracked = version >= 3;
const shared = version >= 2;
assert.ok(version && process.argv.length === (shared ? 4 : 3),
  'Usage: node scripts/retention-model.mjs PATH_TO_RETENTION_BENCH [shared|tracked|joined|volatile]');
const block = shared ? 256 * 1024 : 4096;
const actions = shared ? [3, 1, 1, 3] : [1, 1, 1, 1];

// Each v1 object occupies one or two private blocks. From v2 onward four prefix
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
  // Each resident needs a private block. Even 16 shared residents and eight
  // actions fit the object, reference and action byte limits.
  let slots = Array(shared ? 16 : 12).fill(null);
  const live = new Map();
  let clock = 0;
  const end = (layout = slots) => layout.findLastIndex(id => id !== null) + 1;
  const used = () => slots.filter(id => id !== null).length;
  const oldest = () => [...live.keys()].sort((a, b) => live.get(a).stamp - live.get(b).stamp)[0];

  // Boolean eligibility per block. Equal spans keep the earliest start.
  function largest(eligible) {
    let start = 0, length = 0, run = 0;
    for (const [i, free] of eligible.entries()) {
      run = free ? run + 1 : 0;
      if (run > length) {
        start = i + 1 - run;
        length = run;
      }
    }
    return { start, length };
  }

  // The tracked store remembers just one interval between requests.
  let cursor = { start: 0, length: 0 };
  function place(manifest, stats) {
    const missing = manifest.filter(part => !slots.includes(part));
    const size = missing.length;
    let start = end();
    if (start + size > slots.length) {
      const gap = tracked ? cursor : largest(slots.slice(0, start).map(part => part === null));
      if (gap.length < size) {
        if (used() + size <= slots.length) stats.fragmented_rejections++;
        return false;
      }
      start = gap.start;
      gap.start += size;
      gap.length -= size;
    }
    slots.splice(start, size, ...missing);
    if (shared) stats.new_chunk_bytes += size * block;
    return true;
  }

  function reserve(manifest, after, stats) {
    // Evicting the last owner of a prefix can increase the reservation.
    const need = manifest.filter(part => !after.includes(part)).length;
    const trim = end() - end(after);
    if (trim >= need) {
      cursor.length = 0;
      stats.tail++;
      return true;
    }
    if (trim || cursor.length >= need) return false;
    // v4 may extend a newly freed run through the remembered cursor only.
    // Neither a live block nor an untracked hole can connect two runs.
    const gap = largest(slots.map((part, i) => {
      const remembered = version >= 4 && i >= cursor.start && i < cursor.start + cursor.length;
      return after[i] === null && (part !== null || remembered);
    }));
    if (gap.length < need) return false;
    cursor = gap;
    stats.gap++;
    return true;
  }

  function admit(manifest, stats) {
    if (place(manifest, stats)) return true;
    const limit = tracked ? Math.min(4, live.size) : live.size;
    // v5 caps every queue inspection, including a second chance on a hot key.
    let inspections = 0;
    candidates: for (let i = 0; i < limit; i++) {
      let victim = oldest();
      for (;;) {
        if (version === 5 && ++inspections > 8) break candidates;
        if (!live.get(victim).visited) break;
        live.set(victim, { stamp: clock++, visited: false });
        stats.rotations++;
        victim = oldest();
      }
      live.delete(victim);
      // Derive reachability from all survivors instead of maintaining reference counts.
      const retained = new Set([...live.keys()].flatMap(blocks));
      const after = slots.map(part => retained.has(part) ? part : null);
      if (tracked) {
        stats.attempts++;
        if (actions[victim] || !reserve(manifest, after, stats)) {
          live.set(victim, { stamp: clock++, visited: false });
          continue;
        }
      }
      slots = after;
      stats.invalidations += actions[victim] ?? 0;
      stats.evictions++;
      if (place(manifest, stats)) return true;
      assert.ok(!tracked, 'tracked reservation must fit on first retry');
    }
    assert.ok(tracked, 'offline eviction exhausted all candidates');
    stats.bypasses++;
    return false;
  }

  const phases = Object.entries(trace).map(([phase, ids]) => {
    const stats = {
      phase, requests: ids.length, hits: 0, hit_bytes: 0, admitted_bytes: 0,
      invalidations: 0, peak_hole_bytes: 0, fragmented_rejections: 0, evictions: 0, rotations: 0
    };
    if (shared) stats.new_chunk_bytes = 0;
    if (tracked) Object.assign(stats, { attempts: 0, tail: 0, gap: 0, bypasses: 0 });
    for (const id of ids) {
      const manifest = blocks(id);
      if (live.has(id)) {
        stats.hits++;
        stats.hit_bytes += manifest.length * block;
        live.get(id).visited = policy === 'second-chance';
      } else if (admit(manifest, stats)) {
        live.set(id, { stamp: clock++, visited: false });
        stats.admitted_bytes += manifest.length * block;
      }
      stats.peak_hole_bytes = Math.max(stats.peak_hole_bytes, (end() - used()) * block);
    }
    return stats;
  });
  const residents = [...live.keys()].sort((a, b) => a - b);
  return { version, policy, trace_sha256, phases, residents };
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
