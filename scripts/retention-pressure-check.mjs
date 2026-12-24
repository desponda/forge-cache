// One build per input. Summarize per-run ranks without pooling RPCs.
import assert from 'node:assert/strict';
import { validateWrites, writerSummary } from './lib/pressure-validation.mjs';

const rows = [];
const modes = ['pressure', 'append'];

function validate(row) {
  const { trial, mode } = row;
  const previous = rows.at(-1)?.trial ?? 0;
  assert.ok(Number.isInteger(trial) && trial >= 1 && trial <= 12);
  if (rows.length % 2) assert.equal(trial, previous);
  else if (!(previous === 2 && trial === 1)) assert.equal(trial, previous + 1);
  assert.equal(mode, modes[(trial - 1 + rows.length) % 2]);
  rows.push({ ...row, pair: Math.floor(rows.length / 2) + 1, successful: validateWrites(row) });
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

for (const mode of modes) {
  const runs = rows.filter(row => row.mode === mode);
  console.log(JSON.stringify({ version: 1, mode, ...writerSummary(runs) }));
}
