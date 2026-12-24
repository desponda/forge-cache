// One trusted loopback owner and two independent, long-lived frontends.
import http2 from 'node:http2';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdtempSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { setTimeout as delay } from 'node:timers/promises';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import { blob, digest } from './lib/native-store.mjs';
import loader from '@grpc/proto-loader';
import { fileURLToPath } from 'node:url';

assert.equal(process.argv.length, 3, 'Usage: node scripts/native-frontend.mjs PATH_TO_BINARY');
const defs = loader.loadSync(['build/bazel/remote/execution/v2/remote_execution.proto','google/bytestream/bytestream.proto'], {
  includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true
});
const services = grpc.loadPackageDefinition(defs);
const { Capabilities, ContentAddressableStorage, ActionCache } = services.build.bazel.remote.execution.v2;
const { ByteStream } = services.google.bytestream;

const binary = resolve(process.argv[2]);
const { OK, INVALID_ARGUMENT, NOT_FOUND, FAILED_PRECONDITION, UNAVAILABLE } = grpc.status;
const deadline = () => ({ deadline: Date.now() + 5000 });
const children = new Set();
const root = mkdtempSync(join(tmpdir(), 'forge-frontends-'));
const kill = () => { for (const child of children) child.kill('SIGKILL'); };
for (const event of ['exit', 'SIGTERM', 'SIGINT']) process.on(event, kill);

async function start(cwd, ...args) {
  const env = { PATH: process.env.PATH };
  if (args[0] === 'frontend') env.FORGE_SHARE_READS = '1';
  const child = spawn(binary, args, { cwd, env, stdio: ['ignore', 'pipe', 'inherit'] });
  children.add(child);
  const closed = new Promise(done => child.once('close', () => { children.delete(child); done(); }));
  const lines = createInterface({ input: child.stdout });
  const signal = AbortSignal.timeout(10000);
  const [address] = await Promise.race([
    once(lines, 'line', { signal }),
    once(child, 'exit', { signal }).then(() => { throw Error('server exited before listening'); })
  ]);
  lines.close();
  assert.match(address, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
  const port = address.split(':')[1];
  assert.ok(Number(port) <= 65535);
  const clients = [];
  const connect = Service => {
    const c = new Service(address, grpc.credentials.createInsecure(), { 'grpc.enable_retries': 0 });
    clients.push(c);
    return c;
  };
  const rpc = (client, method) => body => promisify(client[method].bind(client))(body, deadline());
  const cas = connect(ContentAddressableStorage), ac = connect(ActionCache);
  return {
    port, bs: connect(ByteStream), caps: rpc(connect(Capabilities), 'getCapabilities'),
    put: rpc(cas, 'batchUpdateBlobs'), read: rpc(cas, 'batchReadBlobs'),
    missing: rpc(cas, 'findMissingBlobs'), get: rpc(ac, 'getActionResult'), update: rpc(ac, 'updateActionResult'),
    async stop() {
      for (const client of clients) client.close();
      assert.ok(children.has(child), 'unexpected server exit');
      child.kill('SIGTERM');
      const timer = setTimeout(() => child.kill('SIGKILL'), 3000);
      try { await closed; } finally { clearTimeout(timer); }
      assert.ok(child.signalCode === 'SIGTERM' || child.exitCode === 0);
    }
  };
}

const small = blob(Buffer.from('stored'));
const absent = blob(Buffer.from('absent'));
const large = blob(Buffer.concat([Buffer.alloc(65536, 1), Buffer.alloc(65536, 2), Buffer.from('end')]));
const resource = d => 'blobs/' + d.hash + '/' + d.sizeBytes;
const action = { actionDigest: digest(Buffer.from('action')) };
const result = { outputFiles: [{ path: 'out', digest: large.digest }] };

async function write(bs, item, trailing) {
  const resourceName = 'uploads/' + randomUUID() + '/' + resource(item.digest);
  const reply = await new Promise((resolve, reject) => {
    const stream = bs.write(deadline(), (err, response) => err ? reject(err) : resolve(response));
    stream.write({ resourceName, data: item.data.subarray(0, 1) });
    stream.write({ writeOffset: 1, data: item.data.subarray(1), finishWrite: true });
    if (trailing) stream.write({ writeOffset: item.data.length, finishWrite: true });
    stream.end();
  });
  assert.equal(reply.committedSize, item.digest.sizeBytes);
}

async function range(bs) {
  const parts = [];
  const request = { resourceName: resource(large.digest), readOffset: 65534, readLimit: 65539 };
  for await (const frame of bs.read(request, deadline())) parts.push(frame.data);
  assert.ok(Buffer.concat(parts).equals(large.data.subarray(65534, 131073)));
}

async function verify(server, capabilities) {
  assert.deepEqual(await server.caps({}), capabilities);
  const digests = [small.digest, absent.digest, large.digest];
  assert.deepEqual((await server.missing({ blobDigests: digests })).missingBlobDigests, [absent.digest]);
  const { responses } = await server.read({ digests });
  assert.deepEqual(responses.map(r => r.digest), digests);
  assert.deepEqual(responses.map(r => r.status?.code ?? OK), [OK, NOT_FOUND, OK]);
  assert.deepEqual(responses.map(r => r.data), [small.data, Buffer.alloc(0), large.data]);
  const status = item => promisify(server.bs.queryWriteStatus.bind(server.bs))({
    resourceName: 'uploads/' + randomUUID() + '/' + resource(item.digest)
  }, deadline());
  await assert.rejects(status(absent), { code: NOT_FOUND });
  assert.deepEqual(await status(large), { committedSize: large.digest.sizeBytes, complete: true });
  await range(server.bs);
  // The largest signed wire limit must clip to the remaining bytes.
  for (const offset of [large.data.length - 1, large.data.length]) {
    const request = {
      resourceName: resource(large.digest), readOffset: offset, readLimit: '9223372036854775807'
    };
    const parts = [];
    for await (const frame of server.bs.read(request, deadline())) parts.push(frame.data);
    assert.deepEqual(Buffer.concat(parts), large.data.subarray(offset));
  }
  const hit = await server.get(action);
  assert.equal(hit.outputFiles.length, 1);
  assert.equal(hit.outputFiles[0].path, 'out');
  assert.deepEqual(hit.outputFiles[0].digest, large.digest);
}

// Hold HTTP/2 stream credit at zero even after receiving success headers.
async function checkStall(target, item) {
  const session = http2.connect('http://127.0.0.1:' + target.port, { settings: { initialWindowSize: 0 } });
  try {
    const [settings] = await once(session, 'localSettings', { signal: AbortSignal.timeout(5000) });
    assert.equal(settings.initialWindowSize, 0);
    const method = ByteStream.service.Read;
    const bytes = method.requestSerialize({ resourceName: resource(item.digest) });
    const prefix = Buffer.alloc(5);
    prefix.writeUInt32BE(bytes.length, 1);
    const streams = await Promise.all(Array.from({ length: 4 }, async () => {
      const stream = session.request({
        ':method': 'POST', ':path': method.path, 'content-type': 'application/grpc', te: 'trailers'
      });
      stream.end(Buffer.concat([prefix, bytes]));
      const [headers] = await once(stream, 'response', { signal: AbortSignal.timeout(8000) });
      assert.equal(headers[':status'], 200);
      assert.equal(headers['grpc-status'], undefined);
      return stream;
    }));
    await assert.rejects(range(target.bs), { code: grpc.status.RESOURCE_EXHAUSTED });
    await delay(31000);
    assert.ok(streams.every(stream => !stream.closed));
    await range(target.bs);
  } finally {
    session.destroy();
  }
}

async function checkStalledReaders(work, proxy) {
  const dir = mkdtempSync(join(root, 'stalled-'));
  const owner = await start(dir, dir, '0');
  const target = proxy ? await start(work, 'frontend', owner.port, '0') : owner;
  await write(owner.bs, large);
  const item = blob(Buffer.alloc(2 << 20, 42));
  const { responses } = await owner.put({ requests: [item] });
  assert.equal(responses[0].status?.code ?? OK, OK);
  await checkStall(target, item);
  if (proxy) await target.stop();
  await owner.stop();
}

// Rejected response ends before the transport has sent the upload body.
async function checkEarlyRejection(work) {
  const owner = http2.createServer({ settings: { initialWindowSize: 0 } });
  const sessions = new Set(), reads = [], writes = [], batches = [];
  const { Read, Write } = ByteStream.service;
  const { BatchUpdateBlobs } = ContentAddressableStorage.service;
  const expected = [Read, Write, BatchUpdateBlobs, Read];
  let stalled, recovered, received = 0, dispatched = 0;
  owner.on('session', s => {
    sessions.add(s);
    s.once('close', () => sessions.delete(s));
    if (!stalled) {
      stalled = s;
    } else {
      assert.equal(recovered, undefined, 'unexpected extra owner connection');
      recovered = s;
      s.settings({ initialWindowSize: 65535 });
    }
  });
  function reply(s, method = Read, value = { data: small.data }) {
    const bytes = method.responseSerialize(value);
    const prefix = Buffer.alloc(5);
    prefix.writeUInt32BE(bytes.length, 1);
    s.respond({ ':status': 200, 'content-type': 'application/grpc' }, { waitForTrailers: true });
    s.once('wantTrailers', () => s.sendTrailers({ 'grpc-status': '0' }));
    s.end(Buffer.concat([prefix, bytes]));
  }
  owner.on('stream', (s, headers) => {
    s.on('error', () => {}); // Peer may reset a rejected upload.
    const path = headers[':path'];
    if (s.session === recovered) {
      // Only explicitly issued probes may arrive here. Replayed writes have
      // different payloads and would also violate the expected dispatch order.
      const method = expected[dispatched++];
      assert.equal(path, method?.path);
      let frame = Buffer.alloc(0);
      s.on('data', data => {
        assert.ok(frame.length + data.length <= 1024);
        frame = Buffer.concat([frame, data]);
      });
      s.on('end', () => {
        assert.equal(frame[0], 0);
        assert.equal(frame.readUInt32BE(1), frame.length - 5);
        const request = method.requestDeserialize(frame.subarray(5));
        if (method === Read) {
          assert.equal(request.resourceName, resource(small.digest));
          reply(s);
        } else if (method === Write) {
          assert.ok(request.finishWrite);
          assert.deepEqual(request.data, small.data);
          reply(s, Write, { committedSize: small.digest.sizeBytes });
        } else {
          assert.equal(request.requests.length, 1);
          assert.deepEqual(request.requests[0].data, small.data);
          reply(s, BatchUpdateBlobs, { responses: [{ digest: small.digest, status: { code: OK } }] });
        }
      });
      return;
    }
    if (path === Write.path || path === BatchUpdateBlobs.path) {
      const pending = path === Write.path ? writes : batches;
      pending.push(s);
      s.on('data', data => { received += data.length; });
      s.respond({ ':status': 200, 'content-type': 'application/grpc', 'grpc-status': '8',
        'grpc-message': pending.length > 4 ? 'owner resumed' : 'owner busy' }, { endStream: true });
      return;
    }
    assert.equal(headers[':path'], ByteStream.service.Read.path);
    reads.push(s);
    // The first request can race the initial zero-window SETTINGS.
    if (reads.length > 1) s.on('data', data => { received += data.length; });
    if (reads.length === 1 || reads.length > 5) reply(s);
    if (reads.length === 5) reads.slice(1).forEach(stream => reply(stream));
  });
  try {
    owner.listen(0, '127.0.0.1');
    await once(owner, 'listening', { signal: AbortSignal.timeout(3000) });
    const front = await start(work, 'frontend', String(owner.address().port), '0');
    async function read() {
      const parts = [];
      for await (const r of front.bs.read({ resourceName: resource(small.digest) }, deadline())) parts.push(r.data);
      assert.deepEqual(Buffer.concat(parts), small.data);
    }
    // Include warm-up in the lower bound because the timer starts before dispatch.
    const started = performance.now();
    await read(); // Let the transport observe SETTINGS before uploads.
    await Promise.all(Array.from({ length: 4 }, () =>
      assert.rejects(write(front.bs, large), { code: grpc.status.RESOURCE_EXHAUSTED, details: 'owner busy' })));
    assert.equal(writes.length, 4);
    await Promise.all(Array.from({ length: 4 }, read));
    assert.equal(reads.length, 5);
    assert.ok(writes.every(s => !s.closed));
    await assert.rejects(write(front.bs, large), {
      code: grpc.status.RESOURCE_EXHAUSTED, details: 'owner upload queue full'
    });
    assert.equal(writes.length, 4);
    async function reset(streams) {
      await Promise.all(streams.map(s => {
        const closed = once(s, 'close', { signal: AbortSignal.timeout(3000) });
        s.close(http2.constants.NGHTTP2_CANCEL);
        return closed;
      }));
      await afterRelease('read', read);
    }

    // Peer close can precede sender cleanup. Only a local refusal proves
    // no dispatch in this fixture. Never retry an ambiguous write.
    async function afterRelease(kind, call) {
      const until = performance.now() + 2000;
      for (;;) {
        try {
          return await call();
        } catch (error) {
          if (performance.now() >= until || error.code !== grpc.status.RESOURCE_EXHAUSTED ||
              error.details !== 'owner ' + kind + ' queue full') throw error;
          await delay(20);
        }
      }
    }
    await reset(writes);
    await assert.rejects(afterRelease('upload', () => write(front.bs, large)), { code: grpc.status.RESOURCE_EXHAUSTED, details: 'owner resumed' });
    assert.equal(writes.length, 5);

    // Sequential calls release the handler slot, but the transport still holds each batch.
    const item = blob(Buffer.alloc(3 << 20, 42));
    const put = () => front.put({ requests: [item] });
    for (let i = 0; i < 4; i++) {
      await assert.rejects(put(), { code: grpc.status.RESOURCE_EXHAUSTED, details: 'owner busy' });
    }
    assert.equal(batches.length, 4);
    assert.ok(batches.every(s => !s.closed));
    await assert.rejects(put(), { code: grpc.status.RESOURCE_EXHAUSTED, details: 'owner unary queue full' });
    assert.equal(batches.length, 4);
    await reset(batches);
    await assert.rejects(afterRelease('unary', put), { code: grpc.status.RESOURCE_EXHAUSTED, details: 'owner resumed' });
    assert.equal(batches.length, 5);

    // Completed reads can also leave their request bodies waiting for credit.
    // Reset the warm-up streams first. The round trip in reset counts as one.
    const prior = reads.length;
    await reset(reads.filter(s => !s.closed));
    for (let i = 1; i < 8; i++) await afterRelease('read', read);
    const retained = reads.slice(prior);
    assert.equal(retained.length, 8);
    assert.ok(retained.every(s => !s.closed));
    await assert.rejects(read(), { code: grpc.status.RESOURCE_EXHAUSTED, details: 'owner read queue full' });
    assert.equal(reads.length, prior + 8);
    await reset(retained);
    assert.equal(reads.length, prior + 9);
    assert.equal(received, 0);

    // Each reset probe left one body waiting for credit. Fill all three pools
    // again and leave the connection entirely idle, without sending resets.
    const resumed = { code: grpc.status.RESOURCE_EXHAUSTED, details: 'owner resumed' };
    for (let i = 1; i < 4; i++) {
      await assert.rejects(afterRelease('upload', () => write(front.bs, large)), resumed);
      await assert.rejects(afterRelease('unary', put), resumed);
    }
    for (let i = 1; i < 8; i++) await afterRelease('read', read);
    for (const [call, kind] of [[() => write(front.bs, large), 'upload'], [put, 'unary'], [read, 'read']]) {
      await assert.rejects(call(), { code: grpc.status.RESOURCE_EXHAUSTED, details: 'owner ' + kind + ' queue full' });
    }
    const pending = [...writes.slice(-4), ...batches.slice(-4), ...reads.slice(-8)];
    assert.ok(pending.every(s => !s.closed && s.session === stalled));
    await once(stalled, 'close', { signal: AbortSignal.timeout(52000) });
    assert.ok(performance.now() - started >= 45000, 'premature owner disconnect');
    assert.ok(pending.every(s => s.closed));
    assert.equal(received, 0);
    assert.deepEqual([writes.length, batches.length, reads.length], [8, 8, prior + 16]);

    await afterRelease('read', read);
    await afterRelease('upload', () => write(front.bs, small));
    const { responses } = await afterRelease('unary', () => front.put({ requests: [small] }));
    assert.equal(responses.length, 1);
    assert.deepEqual(responses[0].digest, small.digest);
    assert.equal(responses[0].status.code, OK);
    await read();
    await front.stop();
    assert.equal(dispatched, expected.length);
  } finally {
    for (const session of sessions) session.destroy();
    owner.close();
  }
}

async function checkBatchGuard(work) {
  const stub = new grpc.Server();
  const malformed = [
    [{ ...small, data: absent.data }], // Same length, wrong bytes.
    [{ ...small, digest: absent.digest }],
    [small, small],
    [{ ...small, compressor: 1 }]
  ];
  const dispatched = Promise.withResolvers();
  let calls = 0;
  stub.addService(ContentAddressableStorage.service, {
    batchReadBlobs(call, reply) {
      const i = calls++;
      if (i === malformed.length + 1) {
        dispatched.resolve(() => reply(null, {
          responses: [{ digest: small.digest, status: { code: NOT_FOUND } }]
        }));
      } else {
        reply(null, { responses: malformed[i] ?? [small] });
      }
    }
  });
  try {
    const port = await promisify(stub.bindAsync.bind(stub))('127.0.0.1:0', grpc.ServerCredentials.createInsecure());
    const front = await start(work, 'frontend', String(port), '0');
    const read = () => front.read({ digests: [small.digest] });
    const hit = async () => {
      const { responses } = await read();
      assert.equal(responses.length, 1);
      assert.deepEqual(responses[0].digest, small.digest);
      assert.equal(responses[0].status?.code ?? OK, OK);
      assert.deepEqual(responses[0].data, small.data);
    };
    for (let i = 0; i < malformed.length; i++) {
      await assert.rejects(read(), { code: grpc.status.DATA_LOSS });
    }
    await hit();
    // A new caller after dispatch must observe the owner's newer state.
    const pending = read();
    const release = await Promise.race([
      dispatched.promise, pending.then(() => assert.fail('miss resolved before owner reply'))
    ]);
    await hit();
    release();
    const { responses } = await pending;
    assert.equal(responses.length, 1);
    assert.deepEqual(responses[0].digest, small.digest);
    assert.equal(responses[0].status.code, NOT_FOUND);
    assert.equal(responses[0].data.length, 0);
    assert.equal(calls, malformed.length + 3);
    await front.stop();
  } finally {
    stub.forceShutdown();
  }
}

async function checkCancellation(work) {
  const stub = new grpc.Server();
  const replacements = [];
  const released = Promise.withResolvers(), ready = Promise.withResolvers();
  let stalled = 0, cancelled = 0;
  stub.addService(ByteStream.service, {
    read(call) {
      if (call.request.resourceName === resource(small.digest)) {
        stalled++;
        call.on('cancelled', () => { if (++cancelled === 4) released.resolve(); });
        call.write({ data: small.data.subarray(0, 1) });
      } else {
        replacements.push(call);
        if (replacements.length === 4) ready.resolve();
      }
    }
  });
  const bounded = (promise, label) => Promise.race([
    promise,
    once(AbortSignal.timeout(1500), 'abort').then(() => assert.fail(label))
  ]);
  try {
    const port = await promisify(stub.bindAsync.bind(stub))('127.0.0.1:0', grpc.ServerCredentials.createInsecure());
    const front = await start(work, 'frontend', String(port), '0');
    const reads = item => Array.from({ length: 4 }, () =>
      front.bs.read({ resourceName: resource(item.digest) }, deadline()));
    const calls = reads(small);
    const streams = calls.map(call => call[Symbol.asyncIterator]());
    await Promise.all(streams.map(async stream => {
      assert.deepEqual((await stream.next()).value.data, small.data.subarray(0, 1));
    }));
    // Returning headers must not release a transfer slot.
    const fifth = front.bs.read({ resourceName: resource(small.digest) }, deadline());
    await assert.rejects(fifth[Symbol.asyncIterator]().next(), { code: grpc.status.RESOURCE_EXHAUSTED });
    assert.equal(stalled, 4);
    assert.equal(cancelled, 0);
    const ends = streams.map(stream => assert.rejects(stream.next(), { code: grpc.status.CANCELLED }));
    for (const call of calls) call.cancel();
    await bounded(Promise.all([...ends, released.promise]), 'stalled owner calls survived cancellation');

    // Hold every replacement open until all four permits have been reacquired.
    const done = Promise.all(reads(absent).map(async call => {
      const parts = [];
      for await (const frame of call) parts.push(frame.data);
      assert.deepEqual(Buffer.concat(parts), absent.data);
    }));
    await bounded(Promise.race([ready.promise, done]), 'transfer capacity did not recover');
    for (const call of replacements) {
      assert.equal(call.request.resourceName, resource(absent.digest));
      call.write({ data: absent.data });
      call.end();
    }
    await done;
    assert.deepEqual([stalled, cancelled, replacements.length], [4, 4, 4]);
    await front.stop();
  } finally {
    stub.forceShutdown();
  }
}

// An adversarial owner makes truncated streams and early success observable.
async function checkRelay(work) {
  const stub = new grpc.Server();
  let reads = 0, writes = 0, failRead;
  const received = Promise.withResolvers();
  stub.addService(ByteStream.service, {
    read(call) {
      reads++;
      failRead = () => call.emit('error', { code: grpc.status.ABORTED, details: 'owner stopped' });
      call.write({ data: small.data.subarray(0, 2) });
      if (reads === 1) call.end();
    },
    write(call, reply) {
      writes++;
      call.resume();
      call.on('end', () => {
        if (writes === 1) reply(null, { committedSize: '1' });
        else received.resolve(() => reply(null, { committedSize: small.digest.sizeBytes }));
      });
    }
  });
  try {
    const port = await promisify(stub.bindAsync.bind(stub))('127.0.0.1:0', grpc.ServerCredentials.createInsecure());
    const front = await start(work, 'frontend', String(port), '0');
    const read = () => front.bs.read({ resourceName: resource(small.digest) }, deadline());
    await assert.rejects(async () => {
      for await (const frame of read()) assert.ok(frame.data.length);
    }, { code: grpc.status.DATA_LOSS });
    const stream = read()[Symbol.asyncIterator]();
    assert.deepEqual((await stream.next()).value.data, small.data.subarray(0, 2));
    failRead();
    await assert.rejects(stream.next(), { code: grpc.status.ABORTED });
    await assert.rejects(write(front.bs, small), { code: grpc.status.DATA_LOSS });
    const pending = write(front.bs, small);
    const early = pending.then(() => assert.fail('frontend completed before owner acknowledgement'));
    const acknowledge = await Promise.race([received.promise, early]);
    await Promise.race([delay(50), early]);
    acknowledge();
    await pending;
    assert.deepEqual([reads, writes], [2, 2]);
    await front.stop();
  } finally {
    stub.forceShutdown();
  }
}

try {
  const dir = mkdtempSync(join(root, 'owner-'));
  const work = mkdtempSync(join(root, 'stateless-'));
  const owner = await start(dir, dir, '0');
  const a = await start(work, 'frontend', owner.port, '0');
  const b = await start(work, 'frontend', owner.port, '0');
  assert.equal(new Set([owner.port, a.port, b.port]).size, 3);
  const capabilities = await owner.caps({});
  for (const server of [owner, a, b]) {
    const { responses } = await server.put({ requests: [small, { digest: absent.digest, data: small.data }] });
    assert.deepEqual(responses.map(r => r.status?.code ?? OK), [OK, INVALID_ARGUMENT]);
    assert.deepEqual(responses.map(r => r.digest), [small.digest, absent.digest]);
    await assert.rejects(write(server.bs, absent, true), { code: INVALID_ARGUMENT });
    await assert.rejects(server.update({ ...action, actionResult: result }), { code: FAILED_PRECONDITION });
  }
  await write(a.bs, large, false);
  await b.update({ ...action, actionResult: result });
  for (const server of [owner, a, b]) await verify(server, capabilities);
  await owner.stop();
  for (const server of [a, b]) {
    await assert.rejects(server.read({ digests: [small.digest] }), { code: UNAVAILABLE });
    await assert.rejects(server.update({ ...action, actionResult: {} }), { code: UNAVAILABLE });
  }
  const reopened = await start(dir, dir, owner.port);
  for (const server of [a, b]) {
    // Retry only the read probe while the transport reconnects.
    const until = Date.now() + 10000;
    for (;;) {
      try { await server.missing({ blobDigests: [small.digest] }); break; }
      catch (e) {
        if (e.code !== UNAVAILABLE || Date.now() >= until) throw e;
        await delay(100);
      }
    }
    await verify(server, capabilities);
  }
  await verify(reopened, capabilities);
  await a.stop();
  await b.stop();
  await reopened.stop();
  await checkRelay(work);
  await checkCancellation(work);
  await checkBatchGuard(work);
  await Promise.all([checkEarlyRejection(work), checkStalledReaders(work, false), checkStalledReaders(work, true)]);
  assert.deepEqual(readdirSync(work), []);
  console.log('Two loopback frontends passed direct owner checks, loss and recovery');
} finally {
  const closed = [...children].map(child => new Promise(done => child.once('close', done)));
  kill();
  await Promise.all(closed);
  rmSync(root, { recursive: true, force: true });
}
