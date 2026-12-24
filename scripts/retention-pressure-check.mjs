// One build per input. Summarize per-run ranks without pooling RPCs.
import assert from 'node:assert/strict';

const rows = [];
const ranks = [50, 95, 99];
const modes = ['pressure', 'append'];

function distribution(samples) {
  samples.sort((a, b) => a - b);
  return Object.fromEntries(ranks.map(p =>
    ['p' + p + '_ns', samples[Math.ceil(samples.length * p / 100) - 1] ?? null]));
}

function validate(row) {
  const { trial, mode, results, elapsed_ns, survivor_indices: hits } = row;
  const previous = rows.at(-1)?.trial ?? 0;
  assert.ok(Number.isInteger(trial) && trial >= 1 && trial <= 12);
  if (rows.length % 2) assert.equal(trial, previous);
  else if (!(previous === 2 && trial === 1)) assert.equal(trial, previous + 1);
  assert.equal(mode, modes[(trial - 1 + rows.length) % 2]);
  const pressure = mode === 'pressure';
  assert.equal(row.version, 1);
  assert.equal(row.writers, 4);
  assert.equal(row.verified_reopen, true);
  // Shared prefix, one private block per resident, 81-byte encoded action.
  assert.equal(row.capacity_bytes, (pressure ? 9 : 137) * 262144 + 81);
  assert.ok(Number.isSafeInteger(elapsed_ns) && elapsed_ns > 0);
  assert.ok(Array.isArray(results) && results.length === 128);
  let remaining = elapsed_ns;
  const successful = [];
  for (let i = 0; i < results.length; i += 4) {
    const wave = results.slice(i, i + 4);
    for (const { ok, ns } of wave) {
      assert.equal(typeof ok, 'boolean');
      assert.ok(Number.isSafeInteger(ns) && ns > 0);
      if (ok) successful.push(ns);
    }
    // Within each wave calls may overlap. Waves cannot overlap one another.
    remaining -= Math.max(...wave.map(r => r.ns));
    assert.ok(remaining >= 0);
  }
  const n = successful.length;
  if (!pressure) assert.equal(n, 128);
  assert.equal(row.succeeded, n);
  assert.equal(row.rejected, 128 - n);
  assert.equal(row.successes_per_second, n * 1e9 / elapsed_ns);
  for (const [key, value] of Object.entries(distribution(results.map(r => r.ns)))) {
    assert.equal(row[key], value, key);
  }

  // Every seventh replacement releases the last physical block. The pin
  // requires one extra inspection starting with replacement one.
  const replacements = pressure ? n : 0;
  const tail = Math.floor(replacements / 7);
  const inspections = replacements + Math.ceil(replacements / 7);
  assert.deepEqual(row.metrics, {
    stored: pressure ? 8 : 136, tail, gap: replacements - tail,
    full: 128 - n, invalid: 0, inspections, candidates: inspections, rotations: 0
  });

  assert.ok(Array.isArray(hits) && hits.length === (pressure ? 8 : 136));
  assert.equal(hits[0], 0);
  for (const [i, id] of hits.entries()) {
    assert.ok(Number.isInteger(id) && id < 136 && (!i || id > hits[i - 1]));
    if (id >= 8) assert.ok(results[id - 8].ok, 'refused survivor');
  }
  // Work backwards by wave. An older wave can supply only the slots that
  // more recent successes did not fill. Intra-wave commit order is unknown.
  if (pressure) {
    let slots = 7;
    for (let i = 124; i >= 0; i -= 4) {
      const take = Math.min(slots, results.slice(i, i + 4).filter(r => r.ok).length);
      assert.equal(hits.filter(id => id >= i + 8 && id < i + 12).length, take);
      slots -= take;
    }
    assert.deepEqual(hits.slice(1, slots + 1), Array.from({ length: slots }, (_, i) => 8 - slots + i));
  }
  rows.push({ ...row, pair: Math.floor(rows.length / 2) + 1, successful: distribution(successful) });
}

const input = Buffer.alloc(1024 * 1024);
let used = 0;
for await (const chunk of process.stdin) {
  assert.ok(used + chunk.length <= input.length, 'input exceeds 1 MiB');
  used += chunk.copy(input, used);
}
for (const line of input.toString('utf8', 0, used).trimEnd().split('\n')) {
  assert.ok(rows.length < 128 && line.length <= 8192, 'expected at most 64 pairs of 8 KiB rows');
  validate(JSON.parse(line));
}
assert.ok(rows.length && !(rows.length % 2), 'expected complete pressure/append pairs');

function range(values) {
  const sorted = values.filter(v => v !== null).sort((a, b) => a - b);
  if (!sorted.length) return null;
  const mid = Math.floor(sorted.length / 2);
  const median = sorted.length % 2 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2;
  return { min: sorted[0], median, max: sorted.at(-1) };
}

for (const mode of modes) {
  const runs = rows.filter(row => row.mode === mode);
  const summarize = (keys, source) => Object.fromEntries(
    keys.map(key => [key, range(runs.map(row => source(row)[key]))]));
  const keys = ranks.map(p => 'p' + p + '_ns');
  console.log(JSON.stringify({
    version: 1, mode, pairs: runs.length, insufficient_pairs: runs.length < 5,
    ...summarize(['succeeded', 'rejected', 'successes_per_second', 'elapsed_ns'], row => row),
    metrics: summarize(Object.keys(runs[0].metrics), row => row.metrics),
    all: summarize(keys, row => row),
    successful: {
      insufficient_pairs: runs.filter(r => r.succeeded < 100).map(r => r.pair),
      ...summarize(keys, row => row.successful)
    }
  }));
}
