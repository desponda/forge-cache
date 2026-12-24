import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Store, digest } from '../src/store.mjs';

const empty = Buffer.alloc(0);
const block = Buffer.alloc(262144, 7);
const twice = Buffer.concat([block, block]);
const quota = { code: 'QUOTA' };

function memory(t, options) {
  const db = new Store(':memory:', options);
  t.after(() => db.close());
  return db;
}

test('metadata limits default to finite counts and require nonnegative safe integers', t => {
  const info = memory(t).inventory();
  assert.equal(info.maxObjects, 65536);
  assert.equal(info.maxParts, 262144);
  assert.equal(info.partCount, 0);
  for (const key of ['maxObjects', 'maxParts']) {
    for (const n of [-1, 0.5, Infinity, NaN, 2 ** 53, '1', null]) {
      assert.throws(() => memory(t, { [key]: n }), RangeError);
    }
  }
  const none = memory(t, { maxObjects: 0 });
  assert.throws(() => none.put('ac', digest('a'), empty), quota);
});

test('zero payload and part budgets still enforce LRU on empty actions', t => {
  const db = memory(t, { maxBytes: 0, maxObjects: 2, maxParts: 0 });
  const [a, b, c] = ['a', 'b', 'c'].map(x => digest(x));
  for (const key of [a, b, a, c]) db.put('ac', key, empty);
  const info = db.inventory();
  assert.equal(info.revision, 3);
  assert.equal(info.evictions, 1);
  assert.equal(info.objects.length, 2);
  assert.equal(info.partCount, 0);
  assert.deepEqual(db.get('ac', a), empty);
  assert.equal(db.get('ac', b), null);
  assert.deepEqual(db.get('ac', c), empty);
});

test('part pressure counts references, preserves shared chunks and purges stale actions', t => {
  const db = memory(t, { maxParts: 3 });
  const key = digest('action');
  db.put('cas', digest(block), block);
  db.put('ac', key, block);
  db.put('ac', key, twice);
  db.put('ac', key, twice);
  assert.equal(db.inventory().partCount, 3);
  assert.equal(db.inventory().uniqueBytes, block.length);
  db.put('cas', digest(twice), twice);
  const info = db.inventory();
  assert.equal(info.partCount, 2);
  assert.equal(info.invalidations, 1);
  assert.equal(info.evictions, 2);
  assert.equal(db.get('ac', key), null);
  assert.deepEqual(db.get('cas', digest(twice)), twice);
});

test('oversized manifest and failed AC replacement preserve all owners', t => {
  const db = memory(t, { maxParts: 3 });
  const key = digest('a'), other = digest('b');
  db.put('cas', digest(block), block);
  db.put('ac', other, block);
  db.put('ac', key, block);
  const before = db.inventory();
  const large = Buffer.concat([twice, twice]);
  assert.throws(() => db.put('cas', digest(large), large), quota);
  assert.deepEqual(db.inventory(), before);
  assert.throws(() => db.put('ac', key, Buffer.concat([twice, block])), quota);
  assert.deepEqual(db.inventory(), before);
  assert.deepEqual(db.get('ac', other), block);
  assert.deepEqual(db.get('ac', key), block);
  assert.deepEqual(db.get('cas', digest(block)), block);
});

test('restart refuses tighter metadata budgets without dropping data', t => {
  const dir = mkdtempSync(join(tmpdir(), 'forge-limits-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const file = join(dir, 'store.db');
  const limits = { maxObjects: 2, maxParts: 2 };
  const db = new Store(file, limits);
  let before;
  try {
    db.put('cas', digest(twice), twice);
    db.put('ac', digest('empty'), empty);
    before = db.inventory();
  } finally { db.close(); }
  for (const key of Object.keys(limits)) {
    assert.throws(() => new Store(file, { [key]: 1 }).close(), /budget/i);
  }
  const reopened = new Store(file, limits);
  try {
    assert.deepEqual(reopened.inventory(), before);
    assert.deepEqual(reopened.get('cas', digest(twice)), twice);
    assert.deepEqual(reopened.get('ac', digest('empty')), empty);
  } finally { reopened.close(); }
});

test('a commit from another connection invalidates cached usage', t => {
  const dir = mkdtempSync(join(tmpdir(), 'forge-counts-'));
  const file = join(dir, 'store.db');
  const first = new Store(file, { maxObjects: 2 });
  const second = new Store(file, { maxObjects: 2 });
  t.after(() => {
    second.close();
    first.close();
    rmSync(dir, { recursive: true, force: true });
  });
  first.put('ac', digest('one'), empty);
  second.put('ac', digest('two'), empty);
  first.put('ac', digest('three'), empty);
  const info = first.inventory();
  assert.equal(info.objects.length, 2);
  assert.equal(info.evictions, 1);
  assert.deepEqual(first.get('ac', digest('three')), empty);
});
