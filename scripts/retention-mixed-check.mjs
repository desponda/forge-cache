// Matched FIFO pressure trials. Aggregate per-run ranks, never pooled RPCs.
import assert from 'node:assert/strict';
import { distribution, range, validateWrites, writerSummary } from './lib/pressure-validation.mjs';
import { validateUpload } from './lib/pressure-upload.mjs';

const rows = [];

function validate(row) {
  const trial = Math.floor(rows.length / 2) + 1;
  assert.ok(trial <= 12, 'expected at most 12 pairs');
  assert.equal(row.trial, trial);
  assert.equal(row.readers, (trial - 1 + rows.length) % 2 ? 4 : 0);
  assert.equal(row.mode, 'pressure');
  row.successful = validateWrites(row);
  row.pair = trial;
  row.queue = validateUpload(row);
  for (const value of Object.values(row.queue)) assert.ok(Number.isFinite(value) && value >= 0);
  if (rows.length) assert.deepEqual(Object.keys(row.queue).sort(), Object.keys(rows[0].queue).sort());
  assert.ok(row.peak_rss_kib === null || (Number.isSafeInteger(row.peak_rss_kib) && row.peak_rss_kib > 0));

  assert.ok(Array.isArray(row.lanes) && row.lanes.length === row.readers);
  const samples = [];
  for (const { samples_ns: times, progress } of row.lanes) {
    assert.ok(Array.isArray(times) && times.length <= 4096);
    assert.ok(Number.isInteger(progress) && progress >= 0 && progress <= times.length);
    // Each reader issues one request at a time, entirely inside the writer window.
    let remaining = row.elapsed_ns;
    for (const ns of times) {
      assert.ok(Number.isSafeInteger(ns) && ns > 0 && ns <= remaining);
      remaining -= ns;
      samples.push(ns);
    }
  }
  row.read = {
    n: samples.length, ops_per_second: samples.length * 1e9 / row.elapsed_ns,
    ...distribution(samples)
  };
  rows.push(row);
}

// A row holds up to 4 × 4096 read samples and 128 write replies.
const line = Buffer.alloc(320 * 1024);
let used = 0;
for await (const chunk of process.stdin) {
  for (const byte of chunk) {
    if (byte === 10) {
      validate(JSON.parse(line.toString('utf8', 0, used)));
      used = 0;
    } else {
      assert.ok(used < line.length, 'trial exceeds 320 KiB');
      line[used++] = byte;
    }
  }
}
if (used) validate(JSON.parse(line.toString('utf8', 0, used)));
assert.ok(rows.length && rows.length % 2 === 0, 'expected complete trial pairs');

// Exclude both sides if even one reader recorded no interior completion.
const excluded = rows.filter(r => r.lanes.some(l => l.progress === 0)).map(r => r.trial);
for (const readers of [0, 4]) {
  const all = rows.filter(r => r.readers === readers);
  const paired = all.filter(r => !excluded.includes(r.trial));
  const summarize = field => Object.fromEntries(Object.keys(all[0][field]).map(key =>
    [key, range(paired.map(r => r[field][key]))]));
  console.log(JSON.stringify({
    version: 1, readers, trials: all.length, excluded_trials: excluded,
    all_successes: range(all.map(r => r.succeeded)),
    all_progress: range(all.flatMap(r => r.lanes.map(l => l.progress))),
    rss_missing_trials: all.filter(r => r.peak_rss_kib === null).map(r => r.trial),
    peak_rss_kib: range(paired.map(r => r.peak_rss_kib)),
    queue: summarize('queue'),
    write: writerSummary(paired),
    read: readers ? {
      ...summarize('read'),
      insufficient_trials: all.filter(r => r.read.n < 100).map(r => r.trial)
    } : null
  }));
}
