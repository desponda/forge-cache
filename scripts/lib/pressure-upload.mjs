import assert from 'node:assert/strict';

export function uploadTotals(lines) {
  const names = ['direct_calls', 'queued_calls', 'flushes', 'failed_flushes',
    'queue_wait_nanoseconds', 'service_nanoseconds'];
  assert.ok(Array.isArray(lines) && lines.length === names.length);
  return Object.fromEntries(names.map(name => {
    const prefix = 'forge_cache_upload_' + name + '_total ';
    const matches = lines.filter(l => l.startsWith(prefix));
    assert.equal(matches.length, 1, name);
    const value = matches[0].slice(prefix.length);
    assert.match(value, /^\d+$/);
    assert.ok(Number.isSafeInteger(Number(value)));
    return [name, Number(value)];
  }));
}

export function validateUpload(row) {
  const before = uploadTotals(row.upload_before);
  const end = uploadTotals(row.upload);
  assert.equal(before.direct_calls + before.queued_calls, 8);
  assert.equal(before.flushes, 8);
  assert.equal(end.failed_flushes, 0);
  for (const key of Object.keys(before)) assert.ok(end[key] >= before[key], key);
  const delta = key => end[key] - before[key];
  const direct = delta('direct_calls');
  const queued = delta('queued_calls');
  const flushes = delta('flushes');
  const wait = delta('queue_wait_nanoseconds');
  const service = delta('service_nanoseconds');
  assert.equal(direct + queued, 128);
  // A full FIFO store needs a separate replacement for each accepted blob.
  assert.equal(flushes, row.succeeded);
  assert.ok(flushes >= direct + Math.ceil(queued / 4) && flushes <= 128);
  assert.ok(service > 0 && service <= row.elapsed_ns);
  assert.ok(wait <= 4 * row.elapsed_ns && (queued || !wait));
  return {
    direct, queued, flushes, wait_ns_per_call: wait / 128,
    service_ns_per_flush: service / flushes, service_fraction: service / row.elapsed_ns
  };
}
