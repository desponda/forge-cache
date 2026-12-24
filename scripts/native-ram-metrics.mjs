// Local frontend RAM metrics over HTTP/1.1.
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtempSync, rmSync } from 'node:fs';
import { request } from 'node:http';
import { createConnection } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { blob } from './lib/native-store.mjs';

assert.equal(process.argv.length, 3, 'Usage: node scripts/native-ram-metrics.mjs PATH_TO_BINARY');
const binary = resolve(process.argv[2]);
const defs = loader.loadSync('google/bytestream/bytestream.proto', {
  includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true
});
const { ByteStream } = grpc.loadPackageDefinition(defs).google.bytestream;
const { CANCELLED, DATA_LOSS, INVALID_ARGUMENT, NOT_FOUND } = grpc.status;
const credentials = grpc.credentials.createInsecure();
const resource = item => 'blobs/' + item.digest.hash + '/' + item.digest.sizeBytes;
const root = mkdtempSync(join(tmpdir(), 'forge-ram-metrics-'));
const env = { PATH: process.env.PATH };
const children = new Set();
const kill = () => { for (const child of children) child.kill('SIGKILL'); };
process.on('exit', kill);
const items = ['first----', 'second---', 'absent---', 'corrupt--', 'cancel---'].map(text => blob(Buffer.from(text)));
const [first, second, absent, corrupt, pending] = items;
const accepted = Promise.withResolvers(), cancelled = Promise.withResolvers();
const fields = ['resident_bytes', 'resident_keys', 'hits_total', 'misses_total', 'verified_fills_total',
  'failures_total', 'evictions_total', 'coalesced_joins_total'];

async function frontend(port, settings, run) {
  const child = spawn(binary, ['frontend', String(port), '0'], {
    cwd: root, env: { ...env, ...settings }, stdio: ['ignore', 'pipe', 'inherit']
  });
  children.add(child);
  const closed = new Promise(resolve => child.once('close', (code, signal) => {
    children.delete(child);
    resolve({ code, signal });
  }));
  const lines = createInterface({ input: child.stdout });
  let client, completed = false;
  try {
    const signal = AbortSignal.timeout(10000);
    const [line] = await Promise.race([
      once(lines, 'line', { signal }),
      once(child, 'exit', { signal }).then(() => assert.fail('frontend exited before listening'))
    ]);
    const [address, metrics] = line.split(' metrics=');
    const loopback = /^127\.0\.0\.1:[1-9]\d{0,4}$/;
    assert.match(address, loopback);
    if (settings.FORGE_FRONTEND_METRICS_PORT) {
      assert.match(metrics, loopback);
      assert.notEqual(metrics, address);
    } else {
      assert.equal(metrics, undefined);
    }
    client = new ByteStream(address, credentials, { 'grpc.enable_retries': 0 });
    await run(client, metrics);
    completed = true;
  } finally {
    client?.close();
    lines.close();
    if (children.has(child)) child.kill('SIGTERM');
    const timer = setTimeout(() => child.kill('SIGKILL'), 3000);
    try {
      const { code, signal } = await closed;
      if (completed) assert.ok(code === 0 || signal === 'SIGTERM', 'frontend did not stop cleanly');
    } finally {
      clearTimeout(timer);
    }
  }
}

function read(client, item, limit = 0) {
  return client.read({ resourceName: resource(item), readLimit: limit }, { deadline: Date.now() + 5000 });
}

async function exact(client, item, limit) {
  const parts = [];
  for await (const { data } of read(client, item, limit)) parts.push(data);
  assert.deepEqual(Buffer.concat(parts), item.data.subarray(0, limit || item.data.length));
}

async function fails(call, code) {
  await assert.rejects(async () => {
    for await (const frame of call) assert.fail('failed fill sent ' + frame.data.length + ' bytes');
  }, { code });
}

async function check(address, expected) {
  const response = await fetch('http://' + address + '/metrics', { signal: AbortSignal.timeout(5000) });
  assert.equal(response.status, 200);
  assert.match(response.headers.get('content-type'), /^text\/plain; version=0\.0\.4/);
  assert.equal(response.headers.get('cache-control'), 'no-store');
  const text = await response.text();
  const lines = fields.flatMap((field, i) => [
    '# TYPE forge_cache_frontend_ram_' + field + ' ' + (i < 2 ? 'gauge' : 'counter'),
    'forge_cache_frontend_ram_' + field + ' ' + (expected[i] ?? 0)
  ]);
  assert.equal(text, lines.join('\n') + '\n');
}

async function httpStatus(address, options, code) {
  const req = request('http://' + address + '/metrics', {
    signal: AbortSignal.timeout(5000), ...options
  });
  const response = once(req, 'response');
  req.end();
  const [res] = await response;
  assert.equal(res.statusCode, code);
  const parts = [];
  for await (const part of res) parts.push(part);
  assert.equal(Buffer.concat(parts).length, 0);
}

async function checkConnectionBudget(address) {
  const sockets = [];
  async function open() {
    const socket = createConnection({ host: '127.0.0.1', port: Number(address.split(':')[1]) });
    sockets.push(socket);
    await once(socket, 'connect', { signal: AbortSignal.timeout(3000) });
    return socket;
  }
  try {
    const expired = [];
    for (let i = 0; i < 4; i++) {
      const held = await open();
      expired.push(once(held, 'close', { signal: AbortSignal.timeout(8000) }));
      held.write('GET /metrics HTTP/1.1\r\n');
    }
    const fifth = await open();
    const data = [];
    fifth.on('data', chunk => data.push(chunk));
    fifth.on('error', () => {}); // Refusal may reset the TCP connection.
    const refused = new Promise(resolve => fifth.once('close', resolve));
    fifth.end('GET /metrics HTTP/1.1\r\nHost: ' + address + '\r\n\r\n');
    await Promise.race([refused,
      once(AbortSignal.timeout(3000), 'abort').then(() => assert.fail('fifth metrics connection was not dropped'))]);
    assert.equal(data.length, 0);
    assert.ok(sockets.slice(0, 4).every(socket => !socket.destroyed));
    await Promise.all(expired);
  } finally {
    for (const socket of sockets) socket.destroy();
  }
}

async function observed(client, address) {
  const size = first.data.length;
  await check(address, [0, 0, 0, 0, 0, 0, 0]);
  await exact(client, first);
  await exact(client, first, 3);
  await exact(client, second, 3);
  await check(address, [size, 1, 1, 2, 1, 0, 0]);
  await exact(client, second);
  await exact(client, first, 3);
  await check(address, [size, 1, 1, 4, 2, 0, 1]);

  await fails(read(client, absent), NOT_FOUND);
  await fails(read(client, corrupt), DATA_LOSS);
  await fails(client.read({ resourceName: 'other/' + resource(first) }), INVALID_ARGUMENT);
  await check(address, [size, 1, 1, 6, 2, 2, 1]);

  const call = read(client, pending);
  const failure = fails(call, CANCELLED);
  await Promise.race([accepted.promise,
    once(AbortSignal.timeout(3000), 'abort').then(() => assert.fail('cancel fixture did not reach owner'))]);
  call.cancel();
  await failure;
  await Promise.race([cancelled.promise,
    once(AbortSignal.timeout(3000), 'abort').then(() => assert.fail('cancel fixture did not release owner'))]);
  await check(address, [size, 1, 1, 7, 2, 3, 1]);

  await httpStatus(address, { method: 'POST' }, 405);
  await httpStatus(address, { path: '/metrics?object=' + first.digest.hash }, 404);
  await httpStatus(address, { headers: { Host: 'untrusted.example' } }, 403);
  await httpStatus(address, { headers: { Origin: 'https://untrusted.example' } }, 403);
  await checkConnectionBudget(address);
  await check(address, [size, 1, 1, 7, 2, 3, 1]);
}

async function secondHit(client, address) {
  const size = first.data.length;
  await exact(client, first);
  await check(address, [0, 0, 0, 1, 1, 0, 0]);
  await exact(client, first);
  await check(address, [size, 1, 0, 2, 2, 0, 0]);
  await exact(client, first, 3);
  await exact(client, second);
  await check(address, [size, 1, 1, 3, 3, 0, 0]);
  await exact(client, second);
  await check(address, [size, 1, 1, 4, 4, 0, 1]);
}

const stub = new grpc.Server();
const resources = new Map(items.map(item => [resource(item), item]));
stub.addService(ByteStream.service, {
  read(call) {
    const item = resources.get(call.request.resourceName);
    assert.ok(item, 'unexpected owner request');
    if (item === absent) {
      call.emit('error', { code: NOT_FOUND, details: 'missing test blob' });
      return;
    }
    const data = item === corrupt ? Buffer.alloc(item.data.length) : item.data;
    call.write({ data: data.subarray(0, Number(call.request.readLimit) || undefined) });
    if (item === pending) {
      call.on('cancelled', cancelled.resolve);
      accepted.resolve();
    } else {
      call.end();
    }
  }
});

try {
  const port = await promisify(stub.bindAsync.bind(stub))('127.0.0.1:0', grpc.ServerCredentials.createInsecure());
  for (const invalid of ['bad', '65536', String(port)]) {
    await assert.rejects(promisify(execFile)(binary, ['frontend', String(port), '0'], {
      cwd: root, env: { ...env, FORGE_FRONTEND_METRICS_PORT: invalid }, timeout: 5000, killSignal: 'SIGKILL'
    }), { code: 1, stdout: '', stderr: /FORGE_FRONTEND_METRICS_PORT|cannot bind the owner port/ });
  }
  await frontend(port, {}, client => exact(client, first));
  await frontend(port, { FORGE_FRONTEND_METRICS_PORT: '0' }, async (client, metrics) => {
    await exact(client, first);
    await check(metrics, [0, 0, 0, 0, 0, 0, 0]);
  });
  await frontend(port, {
    FORGE_FRONTEND_METRICS_PORT: '0', FORGE_FRONTEND_RAM_BYTES: String(first.data.length)
  }, observed);
  await frontend(port, {
    FORGE_FRONTEND_METRICS_PORT: '0', FORGE_FRONTEND_RAM_BYTES: String(first.data.length),
    FORGE_FRONTEND_RAM_ADMISSION: 'second-hit'
  }, secondHit);
  console.log('Verified frontend RAM metrics, malformed fills, cancellation and HTTP bounds');
} finally {
  stub.forceShutdown();
  const closed = [...children].map(child => new Promise(resolve => child.once('close', resolve)));
  kill();
  await Promise.all(closed);
  rmSync(root, { recursive: true, force: true });
}
