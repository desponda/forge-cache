import test from 'node:test';
import assert from 'node:assert/strict';
import { sample, delta, parseIo } from '../tools/metrics.mjs';

test('missing, malformed and unsafe counters are unavailable, distinct from zero', () => {
  const empty = { wchar:null, syscw:null, write_bytes:null, cancelled_write_bytes:null };
  assert.deepEqual(parseIo(), empty);
  assert.deepEqual(parseIo('wchar: 0\nsyscw: -1\nwrite_bytes: 9007199254740992\nrchar: 1'),
    {...empty, wchar:0});
});

test('deltas preserve RSS endpoints and reject missing or regressed IO counters', () => {
  const before = {userUs:2, systemUs:3, rssBytes:16,
    io:parseIo('wchar: 7\nsyscw: 2\nwrite_bytes: 5')};
  const after = {userUs:6, systemUs:5, rssBytes:8,
    io:parseIo('wchar: 12\nsyscw: 1\ncancelled_write_bytes: 4')};
  assert.deepEqual(delta(before,after), {
    userUs:4, systemUs:2, rssBeforeBytes:16, rssAfterBytes:8,
    io:{wchar:5, syscw:null, write_bytes:null, cancelled_write_bytes:null}
  });
});

test('process samples include CPU and resident bytes even without procfs', () => {
  const metrics = delta(sample(), sample());
  assert.ok(metrics.userUs >= 0 && metrics.systemUs >= 0);
  assert.ok(metrics.rssBeforeBytes > 0 && metrics.rssAfterBytes > 0);
  assert.deepEqual(Object.keys(metrics.io), Object.keys(parseIo()));
});
