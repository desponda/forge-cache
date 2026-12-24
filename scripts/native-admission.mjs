// Linux loopback. Exercise both server roles without gRPC client retries.
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { readFileSync } from 'node:fs';
import http2 from 'node:http2';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import loader from '@grpc/proto-loader';
import { blob, withStore } from './lib/native-store.mjs';

const api = 'build.bazel.remote.execution.v2.ContentAddressableStorage';
const batch = loader.loadSync('build/bazel/remote/execution/v2/remote_execution.proto', {
  includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))]
})[api].BatchReadBlobs;
const missing = '/' + api + '/FindMissingBlobs';
const read = '/google.bytestream.ByteStream/Read';
const item = blob(Buffer.alloc(2 << 20, 19));
const bytes = batch.requestSerialize({ digests: [item.digest] });
const prefix = Buffer.alloc(5);
prefix.writeUInt32BE(bytes.length, 1);
const request = Buffer.concat([prefix, bytes]);
const partial = Buffer.alloc(3 << 20);
partial.writeUInt32BE(4 << 20, 1);

function rpc(session, path) {
  return session.request({
    ':method': 'POST', ':path': path, 'content-type': 'application/grpc', te: 'trailers'
  });
}

async function headers(stream) {
  const [result] = await once(stream, 'response', { signal: AbortSignal.timeout(5000) });
  assert.equal(result[':status'], 200);
  return result['grpc-status'];
}

// A request with no frame and no EOF must be shed before message decoding.
async function overloaded(session, path) {
  const stream = rpc(session, path);
  try {
    const status = await headers(stream).catch(cause => {
      throw Error('no early rejection for ' + path, { cause });
    });
    assert.equal(status, '8', path);
  } finally {
    stream.close(http2.constants.NGHTTP2_CANCEL);
  }
}

async function recovered(session, path, expected) {
  // Allow resets on the other sockets to reach the server.
  for (let i = 0; i < 50; i++) {
    const stream = rpc(session, path);
    let status;
    const record = headers => { status = headers['grpc-status']; };
    stream.on('response', record).on('trailers', record).resume();
    stream.end(Buffer.alloc(5));
    await once(stream, 'end', { signal: AbortSignal.timeout(5000) });
    if (status === expected) return;
    assert.equal(status, '8', path);
    await delay(20);
  }
  assert.fail('admission did not recover for ' + path);
}

async function check({ pid, port, verify }, role) {
  const sessions = [];
  function connect(settings = {}) {
    const client = http2.connect('http://127.0.0.1:' + port, { settings });
    sessions.push(client);
    return client;
  }
  function sample(stage) {
    if (process.platform !== 'linux') return;
    const status = readFileSync('/proc/' + pid + '/status', 'utf8');
    const kb = name => Number(status.match(new RegExp(name + ':\\s+(\\d+) kB'))[1]);
    console.log(JSON.stringify({ role, stage, rssKiB: kb('VmRSS'), peakKiB: kb('VmHWM') }));
  }
  const probe = connect();
  try {
    sample('start');
    const held = [];
    for (const path of [batch.path, read]) {
      // Four streams per socket. Writing beyond the initial receive credit
      // requires the server to consume data on every admitted stream.
      const clients = [connect(), connect()];
      await Promise.all(Array.from({ length: 8 }, async (_, i) => {
        const stream = rpc(clients[i % 2], path);
        held.push(stream);
        assert.equal(stream.write(partial), false);
        await once(stream, 'drain', { signal: AbortSignal.timeout(5000) });
      }));
      await overloaded(probe, path === read ? read : missing);
    }
    assert.ok(held.every(stream => !stream.closed));
    sample('partial');
    for (const stream of held) stream.close(http2.constants.NGHTTP2_CANCEL);
    await recovered(probe, missing, '0');
    await recovered(probe, read, '3'); // An empty ReadRequest is invalid.

    // Issue requests sequentially so active storage operations and frontend
    // forwarding slots cannot account for rejection of the ninth request.
    const stalled = [connect({ initialWindowSize: 0 }), connect({ initialWindowSize: 0 })];
    await Promise.all(stalled.map(client => once(client, 'localSettings', {
      signal: AbortSignal.timeout(5000)
    })));
    for (let i = 0; i < 8; i++) {
      const stream = rpc(stalled[i % 2], batch.path);
      stream.end(request);
      assert.equal(await headers(stream), undefined);
    }
    await overloaded(probe, missing);
    sample('stalled');
    for (const client of stalled) client.destroy();
    await recovered(probe, missing, '0');
    await verify([item]);
    sample('recovered');
  } finally {
    for (const session of sessions) session.destroy();
  }
}

await withStore({}, ({ serve, frontend }) => serve(async owner => {
  await owner.put([item]);
  await check(owner, 'owner');
  await frontend(owner.port, server => check(server, 'frontend'));
}));

async function fillResponses(session, probe) {
  const streams = [];
  for (let i = 0; i < 8; i++) {
    const stream = rpc(session, batch.path);
    streams.push(stream);
    stream.end(request);
    assert.equal(await headers(stream), undefined);
  }
  await overloaded(probe, missing);
  assert.ok(streams.every(stream => !stream.closed));
}

// Each role needs a separate owner. Saturating a shared owner would also
// reject the frontend's requests before it can queue its own responses.
async function checkDrain({ port, verify }, role) {
  const address = 'http://127.0.0.1:' + port;
  const probe = http2.connect(address);
  const blocked = http2.connect(address, { settings: { initialWindowSize: 0 } });
  try {
    await once(blocked, 'localSettings', { signal: AbortSignal.timeout(5000) });
    await recovered(probe, missing, '0');
    const start = performance.now();
    await fillResponses(blocked, probe);

    // Never grant credit or reset a stalled stream. The server must close
    // this socket after the 45-second response deadline, leaving probe usable.
    await once(blocked, 'close', { signal: AbortSignal.timeout(60000) }).catch(cause => {
      throw Error(role + ' did not drain stalled responses', { cause });
    });
    assert.ok(performance.now() - start >= 45000, role + ' closed before the deadline');
    await recovered(probe, missing, '0');
    await verify([item]);
    // A successful probe alone could hide a partial leak.
    const replacement = http2.connect(address, { settings: { initialWindowSize: 0 } });
    try {
      await once(replacement, 'localSettings', { signal: AbortSignal.timeout(5000) });
      await fillResponses(replacement, probe);
    } finally {
      replacement.destroy();
    }
  } finally {
    blocked.destroy();
    probe.destroy();
  }
}

await Promise.all(['owner', 'frontend'].map(role =>
  withStore({}, ({ serve, frontend }) => serve(async owner => {
    await owner.put([item]);
    if (role === 'owner') await checkDrain(owner, role);
    else await frontend(owner.port, server => checkDrain(server, role));
  }))));
