// Linux loopback. Complete a real, admitted ByteStream upload after SIGTERM.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import http2 from 'node:http2';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { blob } from './lib/native-store.mjs';

assert.equal(process.platform, 'linux', 'Graceful SIGTERM fixture requires Linux');
assert.equal(process.argv.length, 3, 'Usage: node scripts/native-shutdown.mjs PATH_TO_BINARY');
const binary = resolve(process.argv[2]);
const definitions = loader.loadSync([
  'google/bytestream/bytestream.proto', 'build/bazel/remote/execution/v2/remote_execution.proto'
], { includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true });
const packages = grpc.loadPackageDefinition(definitions);
const { Write } = packages.google.bytestream.ByteStream.service;
const { ContentAddressableStorage } = packages.build.bazel.remote.execution.v2;
const root = mkdtempSync(join(tmpdir(), 'forge-shutdown-'));
const children = new Map();
const kill = () => { for (const child of children.keys()) child.kill('SIGKILL'); };
process.on('exit', kill);
for (const signal of ['SIGINT', 'SIGTERM']) process.once(signal, () => process.exit(1));

async function within(promise, label, ms = 10000) {
  let timer;
  try {
    return await Promise.race([promise, new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error(label + ' timed out')), ms);
    })]);
  } finally {
    clearTimeout(timer);
  }
}

async function start(label, args) {
  const child = spawn(binary, args, { cwd: root, env: { PATH: process.env.PATH }, stdio: ['ignore', 'pipe', 'pipe'] });
  const closed = once(child, 'close').finally(() => children.delete(child));
  children.set(child, closed);
  const stdout = createInterface({ input: child.stdout });
  const stderr = createInterface({ input: child.stderr });
  const drain = Promise.withResolvers();
  let diagnostics = '';
  stderr.on('line', line => {
    diagnostics = (diagnostics + line + '\n').slice(-2048);
    if (line === 'draining gRPC requests') drain.resolve();
  });
  const [address] = await within(Promise.race([
    once(stdout, 'line'),
    closed.then(() => assert.fail(label + ' exited before listening\n' + diagnostics))
  ]), label + ' listen');
  stdout.close();
  child.stdout.resume();
  assert.match(address, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
  function sendTerm() {
    assert.ok(child.kill('SIGTERM'), label + ' did not accept SIGTERM');
  }
  return {
    address, port: address.split(':')[1], sendTerm,
    async signalDrain() {
      sendTerm();
      await within(Promise.race([
        drain.promise,
        closed.then(() => assert.fail(label + ' exited before reporting drain\n' + diagnostics))
      ]), label + ' signal drain', 5000);
    },
    async expectCleanExit() {
      const status = await within(closed, label + ' clean exit');
      assert.deepEqual(status, [0, null], label + ' did not exit cleanly\n' + diagnostics);
    }
  };
}

function grpcMessage(payload) {
  const header = Buffer.alloc(5);
  header.writeUInt32BE(payload.length, 1);
  return Buffer.concat([header, payload]);
}

function connect(server) {
  const session = http2.connect('http://' + server.address);
  // Stream promises observe errors. Keep a session error from escaping
  // separately as an unhandled EventEmitter error.
  session.on('error', error => session.destroy(error));
  return session;
}

async function finishUploadDuringDrain(owner, item) {
  const session = connect(owner);
  const stream = session.request({
    ':method': 'POST', ':path': Write.path, 'content-type': 'application/grpc', te: 'trailers'
  });
  const parts = [];
  let status, headers;
  stream.on('response', value => { headers = value; });
  stream.on('trailers', value => { status = value['grpc-status']; });
  stream.on('data', bytes => parts.push(bytes));
  const ended = once(stream, 'end');
  // This promise can reject before the prefix and signal observations finish.
  void ended.catch(() => {});
  try {
    const resourceName = 'uploads/term-drain/blobs/' + item.digest.hash + '/' + item.digest.sizeBytes;
    const frames = [];
    const frameSize = 64 << 10;
    for (let offset = 0; offset < item.data.length; offset += frameSize) {
      frames.push(grpcMessage(Write.requestSerialize({
        resourceName: offset === 0 ? resourceName : '',
        writeOffset: offset,
        data: item.data.subarray(offset, offset + frameSize),
        finishWrite: offset + frameSize >= item.data.length
      })));
    }
    const final = frames.pop();
    // Send much more than the initial 128 KiB stream window. A completed
    // write requires credit returned by the owner's admitted upload handler.
    assert.equal(stream.write(Buffer.concat(frames)), false);
    await once(stream, 'drain', { signal: AbortSignal.timeout(5000) });
    assert.equal(headers, undefined, 'upload replied before its final frame');

    const goaway = once(session, 'goaway', { signal: AbortSignal.timeout(5000) });
    const [[code, lastStreamID]] = await Promise.all([goaway, owner.signalDrain()]);
    assert.equal(code, http2.constants.NGHTTP2_NO_ERROR);
    assert.ok(lastStreamID >= stream.id, 'GOAWAY excluded the admitted upload');
    assert.ok(!stream.closed, 'first SIGTERM closed the admitted upload');

    // Keep the request open briefly so the repeated signal reaches an owner
    // that is still draining this stream.
    owner.sendTerm();
    await delay(50);
    assert.ok(!stream.closed, 'repeated SIGTERM closed the admitted upload');
    assert.equal(headers, undefined, 'upload replied before its final frame');
    stream.end(final);

    await within(ended, 'upload acknowledgement');
    assert.equal(headers?.[':status'], 200);
    assert.equal(status, '0');
    const wire = Buffer.concat(parts);
    assert.ok(wire.length >= 5);
    assert.equal(wire[0], 0);
    assert.equal(wire.readUInt32BE(1), wire.length - 5);
    assert.equal(Write.responseDeserialize(wire.subarray(5)).committedSize, item.digest.sizeBytes);
    await owner.expectCleanExit();
  } finally {
    session.destroy();
  }
}

async function verify(owner, item) {
  const client = new ContentAddressableStorage(owner.address, grpc.credentials.createInsecure(), { 'grpc.enable_retries': 0 });
  try {
    const { responses } = await promisify(client.batchReadBlobs.bind(client))(
      { digests: [item.digest] }, { deadline: Date.now() + 5000 });
    assert.equal(responses.length, 1);
    const [response] = responses;
    assert.deepEqual(response.digest, item.digest);
    assert.equal(response.status?.code ?? 0, 0);
    assert.equal(response.compressor, 0);
    assert.deepEqual(response.data, item.data);
  } finally {
    client.close();
  }
}

async function idleDrain(server) {
  const session = connect(server);
  try {
    await once(session, 'remoteSettings', { signal: AbortSignal.timeout(5000) });
    await server.signalDrain();
    await server.expectCleanExit();
  } finally {
    session.destroy();
  }
}

try {
  const ownerDir = join(root, 'owner');
  mkdirSync(ownerDir, { mode: 0o700 });
  const owner = await start('upload owner', [ownerDir, '0']);
  const data = Buffer.alloc((1 << 20) + 35);
  for (let i = 0; i < data.length; i++) data[i] = (i * 13 + (i >>> 12)) & 255;
  const item = blob(data);
  await finishUploadDuringDrain(owner, item);

  const reopened = await start('reopened owner', [ownerDir, '0']);
  await verify(reopened, item);
  const frontend = await start('frontend', ['frontend', reopened.port, '0']);
  await idleDrain(frontend);

  const secondDir = join(root, 'second');
  const thirdDir = join(root, 'third');
  mkdirSync(secondDir, { mode: 0o700 });
  mkdirSync(thirdDir, { mode: 0o700 });
  const second = await start('second owner', [secondDir, '0']);
  const third = await start('third owner', [thirdDir, '0']);
  const shard = [reopened.port, second.port, third.port].join(',');
  const actions = join(root, 'actions');
  mkdirSync(actions, { mode: 0o700 });
  const router = await start('router', ['cluster', actions, '0', shard]);
  await idleDrain(router);
  console.log(JSON.stringify({ fixture: 'sigterm-drain-v1', acknowledgedBytes: item.data.length, idleRoles: ['frontend', 'router'] }));
} finally {
  const closed = [...children.values()];
  kill();
  await Promise.allSettled(closed);
  rmSync(root, { recursive: true, force: true });
}
