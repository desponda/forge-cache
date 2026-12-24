// Independent REAPI wire checks. Only the test client uses Node.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import { uploadTotals } from './lib/pressure-upload.mjs';
import loader from '@grpc/proto-loader';

assert.equal(process.argv.length, 3, 'Usage: node scripts/native-grpc.mjs PATH_TO_BINARY');
const binary = resolve(process.argv[2]);
const defs = loader.loadSync(['build/bazel/remote/execution/v2/remote_execution.proto','google/bytestream/bytestream.proto'], {
  includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true
});
const services = grpc.loadPackageDefinition(defs);
const { Capabilities, ContentAddressableStorage, ActionCache } = services.build.bazel.remote.execution.v2;
const { ByteStream } = services.google.bytestream;

const { OK, INVALID_ARGUMENT, NOT_FOUND, RESOURCE_EXHAUSTED } = grpc.status;
const limit = 3 * 1024 ** 2;
const digest = data => ({
  hash: createHash('sha256').update(data).digest('hex'), sizeBytes: String(data.length)
});
const blob = data => ({ digest: digest(data), data });
const key = d => d.hash + '/' + d.sizeBytes;
const a = blob(Buffer.from([0, 1, 255]));
const b = blob(Buffer.from('second'));
const missing = blob(Buffer.from('bad'));
const empty = blob(Buffer.alloc(0));
const wrongSize = { ...b.digest, sizeBytes: '5' };
const compressed = { ...blob(Buffer.from('compressed')), compressor: 1 };
const x = blob(Buffer.alloc(limit / 2, 13));
const y = blob(Buffer.alloc(limit / 2, 29));
const extra = blob(Buffer.from('!'));

const streamed = blob(Buffer.concat([x.data, y.data, a.data]));
const pathFor = d => 'blobs/' + key(d);
const uploadFor = d => 'uploads/' + randomUUID() + '/' + pathFor(d);
const uploadName = uploadFor(streamed.digest);
const pending = uploadFor(missing.digest);

async function checkExtra(connect, deadline, restarted, dashboard) {
  const bs = connect(ByteStream), ac = connect(ActionCache);
  try {
    await checkStream(bs, deadline, restarted);
    await checkActions(ac, deadline, restarted, dashboard);
  } finally {
    bs.close();
    ac.close();
  }
}

async function checkStream(bs, deadline, restarted) {
  const { CANCELLED, OUT_OF_RANGE } = grpc.status;
  const query = resourceName => promisify(bs.queryWriteStatus.bind(bs))({ resourceName }, deadline());
  const path = pathFor(streamed.digest);
  async function read(resourceName, readOffset = 0, readLimit = 0) {
    const parts = [];
    for await (const part of bs.read({ resourceName, readOffset, readLimit }, deadline())) {
      parts.push(part.data);
    }
    return Buffer.concat(parts);
  }
  function write(frames, cancel = false) {
    return new Promise((resolve, reject) => {
      const stream = bs.write(deadline(), (err, reply) => err ? reject(err) : resolve(reply));
      for (const frame of frames) stream.write(frame);
      if (cancel) setTimeout(() => stream.cancel(), 50);
      else stream.end();
    });
  }
  if (!restarted) {
    await assert.rejects(query(uploadName), { code: NOT_FOUND });
    await assert.rejects(read(path), { code: NOT_FOUND });
    await assert.rejects(read('blobs/bad/1'), { code: INVALID_ARGUMENT });
    await assert.rejects(query(path), { code: INVALID_ARGUMENT });
    const first = { resourceName: pending, data: missing.data.subarray(0, 1) };
    const last = { writeOffset: 1, data: missing.data.subarray(1), finishWrite: true };
    const complete = { resourceName: pending, data: missing.data, finishWrite: true };
    for (const frames of [
      [{ ...complete, resourceName: pathFor(missing.digest) }],
      [first, { ...last, resourceName: uploadFor(missing.digest) }],
      [{ ...complete, data: a.data }], // Correct size, incorrect digest.
      [first], [{ ...first, finishWrite: true }],
      [{ ...complete, data: b.data }], // Longer than declared.
      [complete, { writeOffset: 3, finishWrite: true }]
    ]) await assert.rejects(write(frames), { code: INVALID_ARGUMENT });
    await assert.rejects(write([first, { ...last, writeOffset: 2 }]), { code: OUT_OF_RANGE });
    await assert.rejects(write([first], true), { code: CANCELLED });
    await assert.rejects(write([{...complete, resourceName: pending + '/' + 'x'.repeat(4096)}]),
      { code: RESOURCE_EXHAUSTED });
    const tooLarge = uploadFor({ ...missing.digest, sizeBytes: '16777217' });
    await assert.rejects(write([{ ...complete, resourceName: tooLarge }]), { code: INVALID_ARGUMENT, details: 'blob exceeds 16 MiB' });
    const frames = [], width = 256 * 1024;
    for (let offset = 0; offset < streamed.data.length; offset += width) {
      frames.push({ resourceName: offset ? '' : uploadName, writeOffset: offset,
        data: streamed.data.subarray(offset, offset + width), finishWrite: offset + width >= streamed.data.length });
    }
    assert.equal((await write(frames)).committedSize, streamed.digest.sizeBytes);

    // Four queued writes must leave enough HTTP/2 receive credit for the
    // active streams to send their final frame on this same connection.
    const paused = [];
    const active = Array.from({ length: 4 }, () => new Promise((resolve, reject) => {
      const call = bs.write(deadline(), (err, reply) => err ? reject(err) : resolve(reply));
      call.write({ resourceName: uploadFor(a.digest), data: a.data.subarray(0, 1) });
      paused.push(call);
    }));
    const queued = Array.from({ length: 4 }, () =>
      write([{ resourceName: uploadFor(x.digest), data: x.data, finishWrite: true }]));
    setTimeout(() => {
      for (const call of paused) call.end({ writeOffset: 1, data: a.data.subarray(1), finishWrite: true });
    }, 200);
    const done = await Promise.all([...active, ...queued]);
    assert.deepEqual(done.map(r => r.committedSize),
      [a,a,a,a,x,x,x,x].map(item => item.digest.sizeBytes));
  }
  await assert.rejects(query(pending), { code: NOT_FOUND });
  await assert.rejects(read(pathFor(missing.digest)), { code: NOT_FOUND });
  const state = await query(uploadName);
  assert.equal(state.complete, true);
  assert.equal(state.committedSize, streamed.digest.sizeBytes);
  const size = streamed.data.length;
  for (const [offset, length] of [[0, 0], [65533, 262151], [size - 9, 40], [12345, 0], [size, 0]]) {
    const data = await read(path, offset, length);
    assert.ok(data.equals(streamed.data.subarray(offset, length ? offset + length : undefined)), 'wrong range');
  }
  await Promise.all([0, 1, 65533, size - 7].map(async offset => {
    const data = await read(path, offset, 131072);
    assert.deepEqual(data, streamed.data.subarray(offset, offset + 131072));
  }));
  await assert.rejects(read(path, -1), { code: OUT_OF_RANGE });
  await assert.rejects(read(path, size + 1), { code: OUT_OF_RANGE });
  await assert.rejects(read(path, 0, -1), { code: INVALID_ARGUMENT });
}

async function checkActions(ac, deadline, restarted, dashboard) {
  const request = { actionDigest: digest(Buffer.from('compile')), digestFunction: 1 };
  const get = () => promisify(ac.getActionResult.bind(ac))(request, deadline());
  const put = actionResult => promisify(ac.updateActionResult.bind(ac))({ ...request, actionResult }, deadline());
  const files = item => [{ path: 'lib.o', digest: item.digest }];
  if (!restarted) {
    await assert.rejects(get(), { code: NOT_FOUND });
    await put({ outputFiles: files(a) });
    for (const value of [
      { outputFiles: files(missing) }, { stdoutDigest: missing.digest }, { stderrDigest: missing.digest },
      { outputDirectories: [{ path: 'out', treeDigest: a.digest }] }
    ]) {
      await assert.rejects(put(value), {
        code: value.outputDirectories ? grpc.status.UNIMPLEMENTED : grpc.status.FAILED_PRECONDITION
      });
      assert.deepEqual((await get()).outputFiles[0].digest, a.digest);
    }
    await put({ outputFiles: files(a) });
    assert.deepEqual((await get()).outputFiles[0].digest, a.digest);
    await put({ outputFiles: files(streamed), stdoutDigest: b.digest });
  }
  const result = await get();
  assert.equal(result.outputFiles.length, 1);
  assert.equal(result.outputFiles[0].path, 'lib.o');
  assert.deepEqual(result.outputFiles[0].digest, streamed.digest);
  assert.deepEqual(result.stdoutDigest, b.digest);
  assert.equal(result.exitCode, 0);
  if (restarted) {
    const dependents = async item => {
      const url = 'http://' + dashboard + '/api/ownership?hash=' + item.digest.hash;
      const response = await fetch(url, {signal: AbortSignal.timeout(5000)});
      assert.equal(response.status, 200);
      return (await response.json()).dependentActions;
    };
    assert.equal(await dependents(streamed), 1);
    assert.equal(await dependents(b), 1);
    await put({outputFiles: files(a), stdoutDigest: a.digest, stderrDigest: a.digest});
    assert.equal(await dependents(streamed), 0);
    assert.equal(await dependents(b), 0);
    assert.equal(await dependents(a), 1);
    await assert.rejects(put({outputFiles: files(missing)}), {code: grpc.status.FAILED_PRECONDITION});
    assert.equal(await dependents(a), 1);
    await put(result);
    assert.equal(await dependents(a), 0);
    assert.equal(await dependents(streamed), 1);
  }
}

async function checkMetrics(base, calls, failed, hits, misses, errors, bytes, streamReads, idlePins) {
  const url = 'http://' + base + '/metrics';
  const res = await fetch(url, {signal: AbortSignal.timeout(5000)});
  assert.equal(res.status, 200);
  assert.match(res.headers.get('content-type'), /^text\/plain; version=0\.0\.4/);
  assert.equal(res.headers.get('cache-control'), 'no-store');
  const text = await res.text();
  assert.ok(text.endsWith('\n'));
  const samples = text.trim().split('\n').filter(line => !line.startsWith('#'));
  const joined = Number(text.match(/^forge_cache_bytestream_reads_total\{role="joined"\} (\d+)$/m)?.[1]);
  // Only the four concurrent range reads can overlap.
  assert.ok(Number.isInteger(joined) && joined <= Math.min(streamReads, 3));
  const isUpload = line => line.startsWith('forge_cache_upload_');
  const uploads = uploadTotals(samples.filter(isUpload));
  // The restarted owner has handled just two sequential updates after
  // inventory pagination. ByteStream and action writes do not participate.
  assert.equal(uploads.direct_calls + uploads.queued_calls, calls ? 2 : 0);
  assert.equal(uploads.flushes, calls ? 2 : 0);
  assert.equal(uploads.failed_flushes, 0);
  if (!uploads.queued_calls) assert.equal(uploads.queue_wait_nanoseconds, 0);
  assert.equal(uploads.service_nanoseconds > 0, calls > 0);
  assert.deepEqual(samples.filter(line => !isUpload(line)).sort(), [
    `forge_cache_inventory_idle_pins ${idlePins}`,
    `forge_cache_bytestream_reads_total{role="origin"} ${streamReads - joined}`,
    `forge_cache_bytestream_reads_total{role="joined"} ${joined}`,
    `forge_cache_batch_read_blobs_calls_total{outcome="ok"} ${calls}`,
    `forge_cache_batch_read_blobs_calls_total{outcome="error"} ${failed}`,
    `forge_cache_batch_read_blobs_items_total{outcome="hit"} ${hits}`,
    `forge_cache_batch_read_blobs_items_total{outcome="miss"} ${misses}`,
    `forge_cache_batch_read_blobs_items_total{outcome="error"} ${errors}`,
    `forge_cache_batch_read_blobs_verified_bytes_total ${bytes}`
  ].sort());
}

async function inventory(base, update) {
  const get = path => fetch('http://' + base + path, {signal: AbortSignal.timeout(5000)});
  const home = await get('/');
  assert.equal(home.status, 200);
  assert.match(home.headers.get('content-security-policy'), /frame-ancestors 'none'/);
  for (const path of ['/app.js', '/app.css']) assert.equal((await get(path)).status, 200);
  const path = '/api/inventory';
  assert.equal((await get(path + '?wrong=1')).status, 400);
  const url = 'http://' + base + path;
  assert.equal((await fetch(url, {method:'POST'})).status, 405);
  assert.equal((await fetch(url, {headers:{origin:'https://example.invalid'}})).status, 403);
  const page = async suffix => {
    const res = await get(path + suffix);
    assert.equal(res.status, 200);
    assert.equal(res.headers.get('cache-control'), 'no-store');
    return res.json();
  };
  const added = Array.from({length: 30}, (_,i) => blob(Buffer.from('inventory-' + i)));
  await update({requests: added});
  const stale = await page('');
  const first = await page('');
  assert.notEqual(first.snapshot, stale.snapshot);
  assert.equal((await get(path + '?cursor=' + stale.nextCursor)).status, 410);
  assert.equal(first.items.length, 32);
  assert.equal(first.totals.actions, 1);
  assert.equal(first.totals.objects, 35);
  assert.equal(first.totals.gapBytes, 0);
  assert.equal(first.totals.indexedBytes, first.totals.segmentBytes);
  assert.ok(first.totals.indexedBytes < streamed.data.length);
  const owner = hash => get('/api/ownership?hash=' + hash);
  assert.equal((await owner('bad')).status, 400);
  assert.equal((await owner(extra.digest.hash)).status, 404);
  assert.deepEqual(await (await owner(a.digest.hash)).json(),
    {parts: 1, exclusiveChunks: 0, exclusiveBytes: 0, dependentActions: 0});
  await update({requests:[extra]});
  assert.deepEqual(await (await owner(extra.digest.hash)).json(),
    {parts: 1, exclusiveChunks: 1, exclusiveBytes: 1, dependentActions: 0});
  // Scrapes must not replace the open inventory cursor.
  await checkMetrics(base, 2, 2, 5, 3, 1, limit + a.data.length + b.data.length, 10, 1);
  const suffix = '?cursor=' + first.nextCursor;
  const last = await page(suffix);
  assert.equal(last.snapshot, first.snapshot);
  assert.deepEqual(last.totals, first.totals);
  assert.equal(last.nextCursor, null);
  await checkMetrics(base, 2, 2, 5, 3, 1, limit + a.data.length + b.data.length, 10, 0);
  const rows = first.items.concat(last.items);
  assert.deepEqual(rows.filter(r => r.kind === 'cas').map(r => r.hash).sort(),
    [a,b,x,y,streamed,...added].map(r => r.digest.hash).sort());
  const action = rows.find(r => r.kind === 'action');
  assert.equal(action.hash, digest(Buffer.from('compile')).hash);
  assert.equal(action.actionSizeBytes, '7');
  assert.equal((await get(path + suffix)).status, 410);
  const fresh = await page('');
  assert.equal(fresh.totals.objects, 36);
  assert.equal(fresh.totals.indexedBytes, first.totals.indexedBytes + extra.data.length);
  assert.equal(fresh.totals.gapBytes, 0);
}

async function check(address, restarted, dashboard) {
  const connect = Service => new Service(address, grpc.credentials.createInsecure(),
    { 'grpc.enable_retries': 0 });
  const cas = connect(ContentAddressableStorage);
  const caps = connect(Capabilities);
  const deadline = () => ({ deadline: Date.now() + 10000 });
  const rpc = method => body => promisify(cas[method].bind(cas))(
    { digestFunction: 1, ...body }, deadline());
  const read = rpc('batchReadBlobs'), update = rpc('batchUpdateBlobs');
  async function batch(write, cases) {
    const request = write ? { requests: cases.map(([item]) => item) }
      : { digests: cases.map(([item]) => item.digest), acceptableCompressors: [0] };
    const { responses } = await (write ? update : read)(request);
    const expected = new Map(cases.map(([item, status]) => [key(item.digest), { item, status }]));
    assert.equal(expected.size, cases.length);
    assert.equal(responses.length, cases.length);
    for (const result of responses) {
      const id = key(result.digest);
      assert.ok(expected.has(id), 'unexpected or duplicate ' + id);
      const { item, status } = expected.get(id);
      expected.delete(id);
      assert.equal(result.status?.code ?? OK, status, id);
      if (write) continue;
      assert.equal(result.compressor, 0);
      if (status === OK) {
        assert.deepEqual(digest(result.data), item.digest);
        assert.ok(result.data.equals(item.data), id);
      } else assert.equal(result.data.length, 0, id);
    }
  }
  try {
    if (restarted) await checkMetrics(dashboard, 0, 0, 0, 0, 0, 0, 0, 0);
    const { cacheCapabilities } = await promisify(caps.getCapabilities.bind(caps))({}, deadline());
    assert.deepEqual(cacheCapabilities.digestFunctions, [1]);
    assert.equal(cacheCapabilities.actionCacheUpdateCapabilities.updateEnabled, true);
    assert.equal(cacheCapabilities.maxBatchTotalSizeBytes, String(limit));
    assert.equal(cacheCapabilities.maxCasBlobSizeBytes, String(16 << 20));
    // Local CDC does not make the wire mapping methods available.
    assert.equal(cacheCapabilities.splitBlobSupport, false);
    assert.equal(cacheCapabilities.spliceBlobSupport, false);
    assert.equal(cacheCapabilities.repMaxCdcParams, null);
    assert.equal(cacheCapabilities.fastCdc_2020Params, null);
    if (!restarted) {
      await batch(false, [[a, NOT_FOUND], [empty, OK]]);
      await batch(true, [[a, OK]]);
      await batch(false, [[a, OK]]);
      await batch(true, [
        [a, OK], [{ digest: missing.digest, data: a.data }, INVALID_ARGUMENT],
        [{ digest: wrongSize, data: b.data }, INVALID_ARGUMENT], [compressed, INVALID_ARGUMENT],
        [empty, OK], [b, OK]
      ]);
      await assert.rejects(read({ instanceName: 'other', digests: [a.digest] }), { code: INVALID_ARGUMENT });
      await assert.rejects(read({ digestFunction: 2, digests: [a.digest] }), { code: INVALID_ARGUMENT });
      await assert.rejects(update({ requests: [x, y, extra] }), { code: INVALID_ARGUMENT });
      await batch(false, [[x, NOT_FOUND], [y, NOT_FOUND]]);
      await batch(false, [[extra, NOT_FOUND]]);
      await batch(true, [[x, OK], [y, OK]]);
      await assert.rejects(read({ digests: [x.digest, y.digest, extra.digest] }), { code: INVALID_ARGUMENT });
      await assert.rejects(read({ digests: Array(4097).fill(empty.digest) }), { code: RESOURCE_EXHAUSTED });
      await assert.rejects(update({ requests: Array(4097).fill(empty) }), { code: RESOURCE_EXHAUSTED });
    }
    const { missingBlobDigests } = await rpc('findMissingBlobs')({
      blobDigests: [a.digest, missing.digest, empty.digest, b.digest, wrongSize]
    });
    assert.deepEqual(missingBlobDigests.map(key).sort(), [key(missing.digest), key(wrongSize)].sort());
    await batch(false, [
      [missing, NOT_FOUND], [a, OK], [compressed, NOT_FOUND], [b, OK], [empty, OK],
      [{ digest: wrongSize }, NOT_FOUND], [{ digest: { hash: 'invalid', sizeBytes: '1' } }, INVALID_ARGUMENT]
    ]);
    await batch(false, [[y, OK], [x, OK]]);
    await checkExtra(connect, deadline, restarted, dashboard);
    if (restarted) {
      await assert.rejects(read({instanceName: 'other', digests: [a.digest]}), {code: INVALID_ARGUMENT});
      await assert.rejects(read({digests: [x.digest, y.digest, extra.digest]}), {code: INVALID_ARGUMENT});
      const metrics = 'http://' + dashboard + '/metrics';
      assert.equal((await fetch(metrics, {method: 'POST', signal: AbortSignal.timeout(5000)})).status, 405);
      assert.equal((await fetch(metrics, {
        headers: {origin: 'https://example.invalid'}, signal: AbortSignal.timeout(5000)
      })).status, 403);
      await inventory(dashboard, update);
      await checkMetrics(dashboard, 2, 2, 5, 3, 1, limit + a.data.length + b.data.length, 10, 1);
    }
  } finally {
    cas.close();
    caps.close();
  }
}

async function trial(dir, restarted) {
  const env = { ...process.env };
  delete env.FORGE_INVENTORY_PORT;
  delete env.FORGE_TRACK_OWNERS;
  if (restarted) {
    env.FORGE_INVENTORY_PORT = '0';
    env.FORGE_TRACK_OWNERS = '1';
  }
  const child = spawn(binary, [dir, '0'], { env, cwd: dir, stdio: ['ignore', 'pipe', 'inherit'] });
  const lines = createInterface({ input: child.stdout });
  const closed = new Promise(done => child.once('close', done));
  try {
    const signal = AbortSignal.timeout(10000);
    const [line] = await Promise.race([
      once(lines, 'line', { signal }),
      once(child, 'exit', { signal }).then(() => { throw Error('server exited before listening'); })
    ]);
    const [address, dashboard] = line.split(' inventory=');
    assert.equal(Boolean(dashboard), restarted);
    assert.match(address, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
    assert.ok(Number(address.split(':')[1]) <= 65535);
    await check(address, restarted, dashboard);
    assert.equal(child.exitCode, null);
    assert.equal(child.signalCode, null);
  } finally {
    lines.close();
    if (child.exitCode === null && child.signalCode === null) child.kill('SIGTERM');
    const timer = setTimeout(() => child.kill('SIGKILL'), 3000);
    try { await closed; } finally { clearTimeout(timer); }
  }
  assert.ok(child.signalCode === 'SIGTERM' || child.exitCode === 0, 'unexpected server shutdown');
}

const dir = mkdtempSync(join(tmpdir(), 'forge-native-grpc-'));
try {
  await trial(dir, false);
  await trial(dir, true);
  console.log('Native REAPI capabilities, missing blobs, CAS batches, limits and restart passed');
} finally {
  rmSync(dir, { recursive: true, force: true });
}
