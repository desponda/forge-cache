// Validate writer_wait v1 NDJSON before comparing per-trial statistics.
import assert from 'node:assert/strict';

const order = [[0, 1, 4], [1, 4, 0], [4, 0, 1], [4, 1, 0], [1, 0, 4], [0, 4, 1]];
const rows = [];

function count(n) {
  assert.ok(Number.isSafeInteger(n) && n >= 0, 'expected a nonnegative safe integer');
  return n;
}

function validate(row) {
  const round = Math.floor(rows.length / 3);
  assert.ok(round < order.length, 'too many trials');
  assert.equal(row.version, 1);
  assert.ok([0, 1000].includes(row.pause_us));
  if (rows.length) assert.equal(row.pause_us, rows[0].pause_us);
  assert.equal(row.round, round + 1);
  assert.equal(row.readers, order[round][rows.length % 3]);
  assert.equal(row.cycles, 128);
  assert.equal(row.bytes, 262144);
  assert.equal(row.verified_reopen, true);
  assert.equal(typeof row.timeout, 'boolean');
  let total = 0;
  for (const timing of [row.wait_ns, row.hold_ns]) {
    assert.equal(timing.samples.length, 128);
    const ns = timing.samples.map(count).sort((a, b) => a - b);
    assert.deepEqual([timing.p50, timing.p95, timing.p99, timing.max], [ns[63], ns[121], ns[126], ns[127]]);
    total += ns.reduce((sum, n) => sum + n, 0);
  }
  assert.ok(total <= count(row.elapsed_ns), 'lock intervals exceed elapsed time');

  assert.ok(Array.isArray(row.reads) && row.reads.length === row.readers);
  for (const { old, new: fresh, survivor, generations } of row.reads) {
    assert.equal(count(old) + count(fresh), count(survivor));
    // Interior generations 1..127 contain 63 even and 64 odd generations.
    assert.ok(count(generations) >= Number(old > 0) + Number(fresh > 0));
    assert.ok(generations <= Math.min(old, 63) + Math.min(fresh, 64));
  }
  const insufficient = row.readers > 0 && (
    row.reads.some(r => !r.survivor) || !row.reads.some(r => r.old) || !row.reads.some(r => r.new)
  );
  assert.equal(row.insufficient, insufficient);
  rows.push(row);
}

// Reject oversized lines without accumulating an unbounded string.
const line = Buffer.alloc(16384);
let length = 0;
for await (const chunk of process.stdin) {
  for (const byte of chunk) {
    if (byte === 10) {
      validate(JSON.parse(line.toString('utf8', 0, length)));
      length = 0;
    } else {
      assert.ok(length < line.length, 'trial exceeds 16 KiB');
      line[length++] = byte;
    }
  }
}
if (length) validate(JSON.parse(line.toString('utf8', 0, length)));
assert.ok(rows.length && rows.length % 3 === 0, 'expected complete rounds');

function range(values) {
  if (!values.length) return null;
  values.sort((a, b) => a - b);
  const mid = Math.floor(values.length / 2);
  const median = values.length % 2 ? values[mid] : (values[mid - 1] + values[mid]) / 2;
  return { min: values[0], median, max: values.at(-1) };
}

for (const readers of order[0]) {
  const trials = rows.filter(r => r.readers === readers);
  const usable = trials.filter(r => !r.timeout && !r.insufficient);
  const timings = key => Object.fromEntries(['p50', 'p95', 'p99', 'max'].map(
    p => [p, range(usable.map(r => r[key][p]))]
  ));
  console.log(JSON.stringify({
    version: 1, pause_us: rows[0].pause_us, readers, usable: usable.length,
    insufficient_rounds: trials.filter(r => r.insufficient).map(r => r.round),
    timeout_rounds: trials.filter(r => r.timeout).map(r => r.round),
    snapshots: range(usable.map(r => count(r.reads.reduce((n, x) => n + x.survivor, 0)))),
    elapsed_ns: range(usable.map(r => r.elapsed_ns)),
    wait_ns: timings('wait_ns'), hold_ns: timings('hold_ns')
  }));
}
if (rows.some(r => r.timeout)) process.exitCode = 1;
