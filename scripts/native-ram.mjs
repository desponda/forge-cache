// Single-owner ByteStream RAM cache v1.
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtempSync, rmSync } from 'node:fs';
import http2 from 'node:http2';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { blob, digest } from './lib/native-store.mjs';

assert.equal(process.argv.length, 3, 'Usage: node scripts/native-ram.mjs PATH_TO_BINARY');
const binary = resolve(process.argv[2]);
const definitions = loader.loadSync([
  'build/bazel/remote/execution/v2/remote_execution.proto', 'google/bytestream/bytestream.proto'
], { includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true });
const services = grpc.loadPackageDefinition(definitions);
const { ContentAddressableStorage, ActionCache } = services.build.bazel.remote.execution.v2;
const { ByteStream } = services.google.bytestream;
const { ABORTED, CANCELLED, DATA_LOSS, INVALID_ARGUMENT, NOT_FOUND, RESOURCE_EXHAUSTED, UNAVAILABLE, UNKNOWN } = grpc.status;
const deadline = () => ({ deadline: Date.now() + 8000 });
const frameSize = 65536;
const budget = String(2 << 20);
const credentials = grpc.credentials.createInsecure();
const root = mkdtempSync(join(tmpdir(), 'forge-ram-'));
const paths = { PATH: process.env.PATH };
const children = new Set();
const kill = () => { for (const child of children) child.kill('SIGKILL'); };
process.on('exit', kill);
const resource = item => 'blobs/' + item.digest.hash + '/' + item.digest.sizeBytes;
const fetchRange = (client, item, offset = 0, limit = 0) => client.read({
  resourceName: resource(item), readOffset: offset, readLimit: limit
}, deadline());

async function start(args, settings = {}) {
  const child = spawn(binary, args, { cwd: root, env: { ...paths, ...settings }, stdio: ['ignore', 'pipe', 'inherit'] });
  children.add(child);
  const closed = new Promise(done => child.once('close', () => { children.delete(child); done(); }));
  const lines = createInterface({ input: child.stdout });
  const clients = [];
  try {
    const signal = AbortSignal.timeout(10000);
    const [line] = await Promise.race([
      once(lines, 'line', { signal }),
      once(child, 'exit', { signal }).then(() => assert.fail('service exited before listening'))
    ]);
    const [address, inventory] = line.split(' inventory=');
    assert.match(address, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
    const connect = Service => {
      const client = new Service(address, credentials, { 'grpc.enable_retries': 0 });
      clients.push(client);
      return client;
    };
    const rpc = (client, method) => body => promisify(client[method].bind(client))(body, deadline());
    const cas = connect(ContentAddressableStorage), ac = connect(ActionCache);
    return {
      address, port: address.split(':')[1], inventory, bs: connect(ByteStream),
      put: rpc(cas, 'batchUpdateBlobs'), batch: rpc(cas, 'batchReadBlobs'),
      missing: rpc(cas, 'findMissingBlobs'), get: rpc(ac, 'getActionResult'), update: rpc(ac, 'updateActionResult'),
      async stop() {
        for (const client of clients) client.close();
        assert.ok(children.has(child), 'unexpected service exit');
        child.kill('SIGTERM');
        const timer = setTimeout(() => child.kill('SIGKILL'), 3000);
        try { await closed; } finally { clearTimeout(timer); }
        assert.ok(child.signalCode === 'SIGTERM' || child.exitCode === 0);
      }
    };
  } finally {
    lines.close();
  }
}

const frontend = (port, bytes) => start(['frontend', String(port), '0'],
  bytes === undefined ? {} : { FORGE_FRONTEND_RAM_BYTES: bytes });

async function collect(call) {
  const frames = [];
  for await (const { data } of call) {
    assert.ok(data.length > 0 && data.length <= frameSize);
    frames.push(data);
  }
  return Buffer.concat(frames);
}

async function exact(bs, item, offset = 0, limit = 0) {
  const bytes = await collect(fetchRange(bs, item, offset, limit));
  assert.deepEqual(bytes, item.data.subarray(offset, limit ? offset + limit : undefined));
}

async function failsWithoutFrames(call, code) {
  await assert.rejects(async () => {
    for await (const frame of call) assert.fail('failed owner read disclosed a frame of ' + frame.data.length);
  }, { code });
}

async function ownerReads(owner) {
  const response = await fetch('http://' + owner.inventory + '/metrics', { signal: AbortSignal.timeout(5000) });
  assert.equal(response.status, 200);
  const rows = [...(await response.text()).matchAll(/^forge_cache_bytestream_reads_total\{role="(origin|joined)"\} (\d+)$/gm)];
  assert.deepEqual(rows.map(row => row[1]).sort(), ['joined', 'origin']);
  return rows.reduce((total, row) => total + Number(row[2]), 0);
}

async function readDelta(owner, work, expected) {
  const before = await ownerReads(owner);
  await work();
  const delta = await ownerReads(owner) - before;
  assert.equal(delta, expected);
  return delta;
}

async function holdResponses(front, owner, a, b) {
  const before = await ownerReads(owner);
  const session = http2.connect('http://' + front.address, { settings: { initialWindowSize: 0 } });
  const Read = ByteStream.service.Read;
  const message = Read.requestSerialize({ resourceName: resource(a) });
  const prefix = Buffer.alloc(5);
  prefix.writeUInt32BE(message.length, 1);
  try {
    const [settings] = await once(session, 'localSettings', { signal: AbortSignal.timeout(5000) });
    assert.equal(settings.initialWindowSize, 0);
    const streams = await Promise.all(Array.from({ length: 4 }, async () => {
      const stream = session.request({
        ':method': 'POST', ':path': Read.path, 'content-type': 'application/grpc', te: 'trailers'
      });
      stream.end(Buffer.concat([prefix, message]));
      const [headers] = await once(stream, 'response', { signal: AbortSignal.timeout(5000) });
      assert.equal(headers[':status'], 200);
      assert.equal(headers['grpc-status'], undefined);
      return stream;
    }));
    assert.equal(await ownerReads(owner), before, 'stalled cache hits must avoid the owner');
    await readDelta(owner, () => failsWithoutFrames(fetchRange(front.bs, a), RESOURCE_EXHAUSTED), 0);
    const cancelled = streams.pop();
    const closed = once(cancelled, 'close', { signal: AbortSignal.timeout(5000) });
    cancelled.close(http2.constants.NGHTTP2_CANCEL);
    await closed;

    // The replacement needs a transfer slot and evicts a while three
    // cache-hit readers are still holding that allocation.
    await readDelta(owner, () => exact(front.bs, b), 1);
    assert.ok(streams.every(stream => !stream.closed));
    const responses = streams.map(async stream => {
      const parts = [];
      const trailers = once(stream, 'trailers', { signal: AbortSignal.timeout(8000) });
      for await (const data of stream) parts.push(data);
      assert.equal((await trailers)[0]['grpc-status'], '0');
      const wire = Buffer.concat(parts);
      const payload = [];
      let offset = 0;
      while (offset < wire.length) {
        assert.equal(wire[offset], 0);
        const end = offset + 5 + wire.readUInt32BE(offset + 1);
        assert.ok(end <= wire.length);
        payload.push(Read.responseDeserialize(wire.subarray(offset + 5, end)).data);
        offset = end;
      }
      assert.deepEqual(Buffer.concat(payload), a.data);
    });
    session.settings({ initialWindowSize: 65535 });
    await Promise.all(responses);
  } finally {
    session.destroy();
  }
}

async function realOwner() {
  const dir = mkdtempSync(join(root, 'owner-'));
  const settings = { FORGE_INVENTORY_PORT: '0' };
  const owner = await start([dir, '0'], settings);
  const a = blob(Buffer.concat([Buffer.alloc(1 << 20, 17), Buffer.alloc(327680, 18)]));
  const b = blob(Buffer.alloc(a.data.length, 81));
  const action = { actionDigest: digest(Buffer.from('ram-fixture-action')) };
  const { responses } = await owner.put({ requests: [a, b] });
  assert.deepEqual(responses.map(r => r.status?.code ?? 0), [0, 0]);
  await owner.update({ ...action, actionResult: { outputFiles: [{ path: 'out', digest: b.digest }] } });
  const baseline = await frontend(owner.port);
  const front = await frontend(owner.port, budget);
  const replay = async server => {
    await exact(server.bs, a, 1, 20); // Partial cold misses must not populate.
    await exact(server.bs, a);
    for (let i = 0; i < 4; i++) {
      await exact(server.bs, a);
      await exact(server.bs, a, frameSize - 1, 8);
    }
    await exact(server.bs, a, a.data.length); // EOF is an empty successful range.
  };
  const disabled = await readDelta(owner, () => replay(baseline), 11);
  const enabled = await readDelta(owner, () => replay(front), 2);
  await baseline.stop();
  await readDelta(owner, async () => {
    const check = r => failsWithoutFrames(front.bs.read(r, deadline()), INVALID_ARGUMENT);
    await check({ resourceName: 'other/' + resource(a) });
    await check({ resourceName: resource(a).replace(/^blobs/, 'compressed-blobs/zstd') });
    await check({ resourceName: resource(a), readLimit: -1 });
    await failsWithoutFrames(fetchRange(front.bs, a, a.data.length + 1), grpc.status.OUT_OF_RANGE);
  }, 0);
  await holdResponses(front, owner, a, b);

  // b remains cached and one partial read proves a was evicted without
  // replacing b. A different declared length must still go to the owner.
  await readDelta(owner, async () => {
    await exact(front.bs, b, 1, 1);
    await exact(front.bs, a, 1, 1);
  }, 1);
  const wrongSize = { digest: { ...b.digest, sizeBytes: String(b.data.length + 1) } };
  await readDelta(owner, () => failsWithoutFrames(fetchRange(front.bs, wrongSize), NOT_FOUND), 1);
  await owner.stop();
  await exact(front.bs, b);
  await assert.rejects(front.missing({ blobDigests: [b.digest] }), { code: UNAVAILABLE });
  await assert.rejects(front.get(action), { code: UNAVAILABLE });

  const { stdout } = await promisify(execFile)(binary, ['maintenance', 'evict', dir, b.digest.hash],
    { cwd: root, env: paths, timeout: 10000 });
  assert.match(stdout, /^evicted=1 invalidations=1 reclaimed_bytes=\d+\n$/);
  const reopened = await start([dir, owner.port], settings);
  const until = Date.now() + 10000;
  for (;;) {
    try {
      const { missingBlobDigests } = await front.missing({ blobDigests: [b.digest] });
      assert.deepEqual(missingBlobDigests, [b.digest]);
      break;
    } catch (error) {
      if (error.code !== UNAVAILABLE || Date.now() >= until) throw error;
      await delay(100);
    }
  }
  await assert.rejects(front.get(action), { code: NOT_FOUND });
  const batch = await front.batch({ digests: [b.digest] });
  assert.equal(batch.responses[0].status.code, NOT_FOUND);
  await readDelta(reopened, () => exact(front.bs, b), 0);
  await front.stop();
  const fresh = await frontend(reopened.port, budget);
  await readDelta(reopened, () => failsWithoutFrames(fetchRange(fresh.bs, b), NOT_FOUND), 1);
  await fresh.stop();
  await reopened.stop();
  return { disabled, enabled, avoided: disabled - enabled };
}

async function scriptedOwner() {
  const item = blob(Buffer.from('verified bytes'));
  const aborted = Promise.withResolvers(), accepted = Promise.withResolvers();
  const complete = call => { call.write({ data: item.data }); call.end(); };
  const stub = new grpc.Server();
  let firstFill;
  let calls = 0;
  stub.addService(ByteStream.service, {
    read(call) {
      assert.equal(call.request.resourceName, resource(item));
      switch (++calls) {
        case 1:
          call.emit('error', { code: NOT_FOUND, details: 'not seeded' });
          break;
        case 2:
          call.write({ data: item.data.subarray(1) });
          call.end();
          break;
        case 3:
          call.write({ data: Buffer.alloc(item.data.length, 42) });
          call.end();
          break;
        case 4:
          call.write({ data: Buffer.concat([item.data, Buffer.from([0])]) });
          call.end();
          break;
        case 5:
          call.write({ data: item.data });
          call.emit('error', { code: ABORTED, details: 'abort after complete payload' });
          break;
        case 6:
          call.write({ data: item.data });
          call.on('cancelled', aborted.resolve);
          accepted.resolve();
          break;
        case 7:
          firstFill = call;
          break;
        case 8:
          complete(firstFill);
          complete(call);
          break;
        case 9:
          complete(call);
          break;
        default:
          assert.fail('a verified RAM hit reached the owner');
      }
    }
  });
  try {
    const port = await promisify(stub.bindAsync.bind(stub))('127.0.0.1:0', grpc.ServerCredentials.createInsecure());
    const front = await frontend(port, budget);
    for (const status of [NOT_FOUND, DATA_LOSS, DATA_LOSS, DATA_LOSS, ABORTED]) {
      await failsWithoutFrames(fetchRange(front.bs, item), status);
    }
    const call = fetchRange(front.bs, item);
    const stopped = failsWithoutFrames(call, CANCELLED);
    const wait = promise => Promise.race([
      promise, once(AbortSignal.timeout(3000), 'abort').then(() => assert.fail('owner cancellation fixture stalled'))
    ]);
    await wait(accepted.promise);
    call.cancel();
    await Promise.all([stopped, wait(aborted.promise)]);
    // Hold the first fill at the owner until the second has gone upstream.
    await Promise.all([exact(front.bs, item), exact(front.bs, item)]);
    assert.equal(calls, 8);
    await exact(front.bs, item, 1, 6);
    assert.equal(calls, 8);

    // A different frontend instance cannot see the verified entry.
    const other = await frontend(port, budget);
    await exact(other.bs, item);
    assert.equal(calls, 9);
    await other.stop();
    await front.stop();
  } finally {
    stub.forceShutdown();
  }
}

async function ownerWithoutTrailers() {
  const item = blob(Buffer.from('complete payload without a status'));
  const Read = ByteStream.service.Read;
  const message = Read.responseSerialize({ data: item.data });
  const prefix = Buffer.alloc(5);
  prefix.writeUInt32BE(message.length, 1);
  const stub = http2.createServer();
  const sessions = new Set();
  let calls = 0;
  stub.on('session', session => {
    sessions.add(session);
    session.once('close', () => sessions.delete(session));
  });
  stub.on('stream', (stream, headers) => {
    assert.equal(headers[':path'], Read.path);
    calls++;
    stream.resume();
    stream.respond({ ':status': 200, 'content-type': 'application/grpc' });
    stream.end(Buffer.concat([prefix, message]));
  });
  stub.listen(0, '127.0.0.1');
  try {
    await once(stub, 'listening', { signal: AbortSignal.timeout(5000) });
    const front = await frontend(stub.address().port, budget);
    for (let i = 0; i < 2; i++) {
      await failsWithoutFrames(fetchRange(front.bs, item), UNKNOWN);
    }
    assert.equal(calls, 2);
    await front.stop();
  } finally {
    for (const session of sessions) session.destroy();
    stub.close();
  }
}

try {
  for (const value of ['-1', 'bad', '268435457']) {
    await assert.rejects(promisify(execFile)(binary, ['frontend', '1', '0'], {
      cwd: root, env: { ...paths, FORGE_FRONTEND_RAM_BYTES: value }, timeout: 3000, killSignal: 'SIGKILL'
    }), { code: 1, signal: null, stdout: '' });
  }
  const reads = await realOwner();
  await scriptedOwner();
  await ownerWithoutTrailers();
  console.log(JSON.stringify({ fixture: 'native-ram-v1', ownerReadCalls: reads }));
} finally {
  const closed = [...children].map(child => new Promise(done => child.once('close', done)));
  kill();
  await Promise.all(closed);
  rmSync(root, { recursive: true, force: true });
}
