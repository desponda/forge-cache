import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { mkdirSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { request } from 'node:http';
import { createConnection } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { blob } from './lib/native-store.mjs';

assert.equal(process.platform, 'linux', 'SIGSTOP fixture requires Linux /proc');
assert.equal(process.argv.length, 3, 'Expected path to forge-service');
const binary = resolve(process.argv[2]);
const root = mkdtempSync(join(tmpdir(), 'forge-mirror-metrics-'));
const children = new Set();
const definitions = loader.loadSync([
  'build/bazel/remote/execution/v2/remote_execution.proto', 'google/bytestream/bytestream.proto'
], { includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String });
const packages = grpc.loadPackageDefinition(definitions);
const { ContentAddressableStorage } = packages.build.bazel.remote.execution.v2;
const { ByteStream } = packages.google.bytestream;
const deadline = () => ({ deadline: Date.now() + 12000 });

async function start(name, groups = [], inventory = false, port = '0') {
  const dir = join(root, name);
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  const args = groups.length ? ['cluster', dir, '0', ...groups] : [dir, port];
  const env = { PATH: process.env.PATH };
  if (groups.length) env.FORGE_MIRROR_ACKS = '2';
  if (inventory) env.FORGE_INVENTORY_PORT = '0';
  const child = spawn(binary, args, { env, stdio: ['ignore', 'pipe', 'inherit'] });
  const exited = once(child, 'exit');
  const clients = [];
  const stop = async () => {
    for (const client of clients) client.close();
    if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
    await exited;
    children.delete(stop);
  };
  children.add(stop);
  const lines = createInterface({ input: child.stdout });
  try {
    const [line] = await Promise.race([
      once(lines, 'line', { signal: AbortSignal.timeout(10000) }),
      exited.then(() => { throw Error(name + ' exited before listening'); })
    ]);
    const [address, metrics] = line.split(' inventory=');
    assert.match(address, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
    if (inventory) assert.match(metrics, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
    else assert.equal(metrics, undefined);
    const connect = Service => {
      const client = new Service(address, grpc.credentials.createInsecure(), { 'grpc.enable_retries': 0 });
      clients.push(client);
      return client;
    };
    const cas = connect(ContentAddressableStorage);
    const stream = connect(ByteStream);
    const rpc = (method, body) => promisify(cas[method].bind(cas))({ ...body, digestFunction: 1 }, deadline());
    return { child, port: address.split(':')[1], metrics, rpc, stop, stream };
  } finally {
    lines.close();
    child.stdout.resume();
  }
}

function http(address, path = '/metrics', method = 'GET', headers = {}) {
  return new Promise((resolve, reject) => {
    const req = request(`http://${address}${path}`, {
      method, headers, agent: false, signal: AbortSignal.timeout(8000)
    }, async res => {
      try {
        let body = '';
        for await (const chunk of res) {
          body += chunk.toString();
          assert.ok(body.length <= 16384, 'oversized scrape');
        }
        resolve({ status: res.statusCode, body, type: res.headers['content-type'] });
      } catch (error) {
        reject(error);
      }
    });
    req.on('error', reject);
    req.end();
  });
}

const key = (name, group, peer) => `forge_mirror_${name}_total{group="${group}"${peer === undefined ? '' : `,peer="${peer}"`}}`;
const expected = new Map();
for (let group = 0; group < 2; ++group) {
  for (let peer = 0; peer < 3; ++peer) {
    for (const name of ['read_attempts', 'read_selected_items', 'deadline_failures', 'skipped_calls']) {
      expected.set(key(name, group, peer), 0);
    }
  }
  for (const name of ['degraded_write_items', 'repair_completions', 'repair_failures', 'repair_transfer_deferrals']) expected.set(key(name, group), 0);
}
const bump = (name, group, peer, count = 1) => {
  const entry = key(name, group, peer);
  expected.set(entry, expected.get(entry) + count);
};

async function scrape(router) {
  const { status, body, type } = await http(router.metrics);
  assert.equal(status, 200);
  assert.equal(type, 'text/plain; version=0.0.4; charset=utf-8');
  const result = new Map();
  const families = new Set();
  for (const line of body.trimEnd().split('\n')) {
    if (line.startsWith('# HELP ')) continue;
    if (line.startsWith('# TYPE ')) {
      const match = /^# TYPE (forge_mirror_[a-z_]+_total) counter$/.exec(line);
      assert.ok(match);
      families.add(match[1]);
      continue;
    }
    const entry = /^(forge_mirror_[a-z_]+_total)(\{group="[01]"(?:,peer="[012]")?\}) (\d+)$/.exec(line);
    assert.ok(entry, line);
    assert.ok(families.has(entry[1]));
    const label = entry[1] + entry[2];
    assert.ok(expected.has(label));
    assert.ok(!result.has(label));
    result.set(label, Number(entry[3]));
  }
  assert.equal(result.size, expected.size);
  assert.equal(families.size, 8);
  return result;
}

async function observeRepairs(router, name, target) {
  const stop = Date.now() + 15000;
  for (;;) {
    const current = await scrape(router);
    const value = current.get(key(name, 0));
    if (value >= target) return current;
    assert.ok(Date.now() < stop, `timed out waiting for ${name}`);
    await sleep(150);
  }
}

async function puts(server, items, outcomes = items.map(() => grpc.status.OK)) {
  const { responses } = await server.rpc('batchUpdateBlobs', { requests: items });
  assert.deepEqual(responses.map(item => item.digest), items.map(item => item.digest));
  assert.deepEqual(responses.map(item => item.status?.code ?? grpc.status.OK), outcomes);
}

async function verify(server, items) {
  const { responses } = await server.rpc('batchReadBlobs', { digests: items.map(item => item.digest) });
  assert.deepEqual(responses.map(item => item.digest), items.map(item => item.digest));
  assert.deepEqual(responses.map(item => item.status?.code ?? grpc.status.OK), items.map(() => grpc.status.OK));
  assert.deepEqual(responses.map(item => item.data), items.map(item => item.data));
}

async function pause(owner) {
  assert.ok(owner.child.kill('SIGSTOP'));
  const stop = Date.now() + 2000;
  while (Date.now() < stop) {
    if (/^State:\s+T\b/m.test(readFileSync(`/proc/${owner.child.pid}/status`, 'utf8'))) return;
    await sleep(10);
  }
  assert.fail('owner did not stop');
}

function writeStream(server, item) {
  return new Promise((resolve, reject) => {
    const call = server.stream.write(deadline(), (error, reply) => error ? reject(error) : resolve(reply));
    const { hash, sizeBytes } = item.digest;
    call.end({
      resourceName: `uploads/mirror-metrics/blobs/${hash}/${sizeBytes}`,
      data: item.data, finishWrite: true
    });
  });
}

async function testSlowScrapes(router) {
  const port = Number(router.metrics.split(':')[1]);
  const clients = [];
  try {
    const closed = [];
    for (let i = 0; i < 4; ++i) {
      const socket = createConnection({ host: '127.0.0.1', port });
      clients.push(socket);
      await once(socket, 'connect', { signal: AbortSignal.timeout(3000) });
      closed.push(once(socket, 'close', { signal: AbortSignal.timeout(7000) }));
      socket.write('GET /metrics HTTP/1.1\r\n');
    }
    await assert.rejects(http(router.metrics), error => ['ECONNRESET', 'EPIPE'].includes(error.code));
    await Promise.all(closed);
    assert.deepEqual(await scrape(router), expected);
  } finally {
    for (const socket of clients) socket.destroy();
  }
}

const [left, right, batchItem, streamItem] =
  ['alpha', 'delta', 'beta', 'fresh stream output'].map(text => blob(Buffer.from(text)));
assert.deepEqual([left, right, batchItem, streamItem].map(item => parseInt(item.digest.hash.slice(0, 2), 16) % 2), [0, 1, 0, 0]);
const owners = [];
try {
  for (let i = 0; i < 6; ++i) owners.push(await start(`owner${i}`));
  const groups = [owners.slice(0, 3), owners.slice(3)].map(triple => triple.map(owner => owner.port).join(','));
  const router = await start('actions', groups, true);
  assert.deepEqual(await scrape(router), expected);
  assert.equal((await http(router.metrics, '/metrics', 'POST')).status, 405);
  assert.equal((await http(router.metrics, '/')).status, 404);
  assert.equal((await http(router.metrics, '/metrics', 'GET', { host: 'other.example' })).status, 403);
  assert.equal((await http(router.metrics, '/metrics', 'GET', { origin: 'http://other.example' })).status, 403);

  await puts(router, [left, right]);
  for (let peer = 0; peer < 3; ++peer) {
    await verify(router, peer === 0 ? [left, left, right] : [left, right]);
    for (let group = 0; group < 2; ++group) {
      bump('read_attempts', group, peer);
      bump('read_selected_items', group, peer, group === 0 && peer === 0 ? 2 : 1);
    }
  }
  const chunks = [];
  const { hash, sizeBytes } = right.digest;
  for await (const frame of router.stream.read({ resourceName: `blobs/${hash}/${sizeBytes}` }, deadline())) {
    chunks.push(frame.data);
  }
  assert.deepEqual(Buffer.concat(chunks), right.data);
  bump('read_attempts', 1, 0);
  bump('read_selected_items', 1, 0);
  assert.deepEqual(await scrape(router), expected);

  await pause(owners[0]);
  await verify(router, [left]);
  bump('read_attempts', 0, 0);
  bump('deadline_failures', 0, 0);
  bump('read_attempts', 0, 1);
  bump('read_selected_items', 0, 1);
  assert.deepEqual(await scrape(router), expected);
  await puts(router, [batchItem, { ...batchItem, data: Buffer.from('bad') }],
    [grpc.status.OK, grpc.status.INVALID_ARGUMENT]);
  assert.equal((await writeStream(router, streamItem)).committedSize, streamItem.digest.sizeBytes);
  bump('degraded_write_items', 0, undefined, 2);
  bump('skipped_calls', 0, 0, 2);

  const failed = await observeRepairs(router, 'repair_failures', 1);
  expected.set(key('repair_failures', 0), failed.get(key('repair_failures', 0)));
  assert.deepEqual(failed, expected);
  assert.ok(owners[0].child.kill('SIGCONT'));
  const recovered = await observeRepairs(router, 'repair_completions', 2);
  bump('repair_completions', 0, undefined, 2);
  assert.ok(recovered.get(key('repair_failures', 0)) >= expected.get(key('repair_failures', 0)));
  expected.set(key('repair_failures', 0), recovered.get(key('repair_failures', 0)));
  assert.deepEqual(recovered, expected);
  for (const owner of owners.slice(0, 3)) await verify(owner, [batchItem, streamItem]);
  await testSlowScrapes(router);

  await router.stop();
  // An offline member still owns its port. A metrics listener must never take it.
  const saved = owners[0].port;
  await owners[0].stop();
  const conflict = spawnSync(binary, ['cluster', join(root, 'actions'), '0', ...groups], {
    env: { PATH: process.env.PATH, FORGE_INVENTORY_PORT: saved },
    encoding: 'utf8', timeout: 10000, killSignal: 'SIGKILL'
  });
  assert.ifError(conflict.error);
  assert.equal(conflict.status, 1);
  assert.match(conflict.stderr, /router metrics cannot bind an owner port/);
  owners[0] = await start('owner0', [], false, saved);
  await verify(owners[0], [batchItem, streamItem]);
  const restarted = await start('actions', groups, true);
  for (const label of expected.keys()) expected.set(label, 0);
  assert.deepEqual(await scrape(restarted), expected);
  await restarted.stop();
  const withoutInventory = await start('actions', groups);
  await verify(withoutInventory, [left, right]);
  console.log('mirror metrics fixture passed');
} finally {
  await Promise.allSettled([...children].map(stop => stop()));
  rmSync(root, { recursive: true, force: true });
}
