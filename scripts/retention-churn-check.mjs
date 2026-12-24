// Independent v1 oracle. Read one complete sequence of paired trials from stdin.
import assert from 'node:assert/strict';

const policies = ['fifo', 'second-chance'];
const rows = [];
const block = 256 * 1024;
const writes = 64;
// A 64-byte hex digest and three-byte size varint encode to 70 bytes.
// Add the Digest and OutputFile wrappers and the "out.o" path.
const actionBytes = 70 + 2 + 2 + 7;
const quantiles = { p50_ns: 50, p95_ns: 95, p99_ns: 99, max_ns: 100 };

function count(value) {
  assert.ok(Number.isSafeInteger(value) && value >= 0, 'expected a nonnegative safe integer');
  return value;
}

function timing(t, elapsed, lanes) {
  const n = count(t.n);
  assert.ok(Array.isArray(t.samples_ns) && t.samples_ns.length === n);
  const ns = t.samples_ns.map(count).sort((a, b) => a - b);
  assert.ok(count(ns.reduce((sum, x) => sum + x, 0)) <= elapsed * lanes);
  assert.ok(!n || ns.at(-1) <= elapsed);
  for (const [key, pct] of Object.entries(quantiles)) {
    assert.equal(t[key], n ? ns[Math.ceil(n * pct / 100) - 1] : null, key);
  }
  assert.equal(t.insufficient, n < 100);
  assert.equal(t.ops_per_second, n * 1e9 / elapsed);
  delete t.samples_ns;
}

function validate(row) {
  const trial = Math.floor(rows.length / 4) + 1;
  const position = rows.length % 4;
  assert.ok(trial <= 12);
  assert.equal(row.version, 1);
  assert.equal(row.trial, trial);
  assert.equal(row.readers, position < 2 ? 1 : 4);
  const order = trial % 2 ? [0, 1, 1, 0] : [1, 0, 0, 1];
  assert.equal(row.policy, policies[order[position]]);
  assert.equal(row.block_bytes, block);
  assert.equal(row.blob_bytes, 2 * block);
  assert.equal(row.action_bytes, actionBytes);
  assert.equal(row.capacity_bytes, 9 * block + actionBytes);
  assert.equal(row.verified_reopen, true);
  assert.ok(row.peak_rss_kib === null || count(row.peak_rss_kib) > 0);
  assert.ok(count(row.elapsed_ns) > 0);
  assert.equal(row.write.n, writes);
  assert.ok(count(row.read.n) <= 16384);
  timing(row.write, row.elapsed_ns, 1);
  timing(row.read, row.elapsed_ns, row.readers);
  assert.ok(Array.isArray(row.progress) && row.progress.length === row.readers);
  assert.ok(row.progress.reduce((sum, value) => sum + count(value), 0) <= row.read.n);

  // The pinned first key returns to the front every seven replacements.
  // Each visit is either a rotation or a rejected candidate. The other
  // seven slots cycle in physical order, reaching the tail once per cycle.
  const visits = Math.ceil(writes / 7);
  const tails = Math.floor(writes / 7);
  const rotations = count(row.metrics.rotations);
  // A warmup read precedes the writer, so second chance must rotate at least once.
  if (row.policy === 'fifo') assert.equal(rotations, 0);
  else assert.ok(rotations >= 1 && rotations <= visits);
  assert.deepEqual(row.metrics, {
    stored: 8, tail: tails, gap: writes - tails, full: 0, invalid: 0,
    inspections: writes + visits, candidates: writes + visits - rotations, rotations
  });
  rows.push(row);
}

// Bound input before JSON decoding even if a producer never ends its line.
const line = Buffer.alloc(320 * 1024);
let length = 0;
for await (const chunk of process.stdin) {
  for (const byte of chunk) {
    if (byte === 10) {
      validate(JSON.parse(line.toString('utf8', 0, length)));
      length = 0;
    } else {
      assert.ok(length < line.length, 'trial exceeds 320 KiB');
      line[length++] = byte;
    }
  }
}
if (length) validate(JSON.parse(line.toString('utf8', 0, length)));
assert.ok(rows.length && rows.length % 4 === 0, 'expected complete paired trials');

function range(values) {
  if (!values.length) return null;
  values.sort((a, b) => a - b);
  const mid = Math.floor(values.length / 2);
  const median = values.length % 2 ? values[mid] : (values[mid - 1] + values[mid]) / 2;
  return { min: values[0], median, max: values.at(-1) };
}

for (const readers of [1, 4]) {
  const width = rows.filter(r => r.readers === readers);
  // Keep both sides out of comparisons if any reader made no interior progress.
  const excluded = new Set(width.filter(r => r.progress.includes(0)).map(r => r.trial));
  for (const policy of policies) {
    const trials = width.filter(r => r.policy === policy);
    const paired = trials.filter(r => !excluded.has(r.trial));
    const rounds = predicate => trials.filter(predicate).map(r => r.trial);
    const stats = kind => ({
      insufficient_trials: rounds(r => r[kind].insufficient),
      ...Object.fromEntries(['n', 'ops_per_second', ...Object.keys(quantiles)].map(
        key => [key, range(paired.map(r => r[kind][key]))]
      ))
    });
    console.log(JSON.stringify({
      version: 1, policy, readers, trials: trials.length, paired: paired.length,
      insufficient_pairs: paired.length < 5, excluded_trials: [...excluded],
      stalled_trials: rounds(r => r.progress.includes(0)),
      all_progress: range(trials.flatMap(r => r.progress)),
      all_reads: range(trials.map(r => r.read.n)),
      rss_missing_trials: rounds(r => r.peak_rss_kib === null),
      elapsed_ns: range(paired.map(r => r.elapsed_ns)),
      peak_rss_kib: range(paired.map(r => r.peak_rss_kib).filter(v => v !== null)),
      rotations: range(paired.map(r => r.metrics.rotations)),
      read: stats('read'), write: stats('write')
    }));
  }
}
