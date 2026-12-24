// Verify placement through six independent owner endpoints, never cluster metadata.
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { blob, digest } from './lib/native-store.mjs';

assert.equal(process.argv.length, 3, 'Expected path to forge-service');
const binary = resolve(process.argv[2]);
const defs = loader.loadSync([
  'build/bazel/remote/execution/v2/remote_execution.proto', 'google/bytestream/bytestream.proto'
], { includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true });
const services = grpc.loadPackageDefinition(defs);
const { ContentAddressableStorage, ActionCache } = services.build.bazel.remote.execution.v2;
const { ByteStream } = services.google.bytestream;
const { OK, INVALID_ARGUMENT, NOT_FOUND, UNAVAILABLE } = grpc.status;
const deadline = () => ({ deadline: Date.now() + 10000 });
const servers = new Set();
const root = mkdtempSync(join(tmpdir(), 'forge-cluster-'));

async function start(name, port = '0', shards = [], env = {}) {
  const dir = join(root, name);
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  const args = shards.length ? ['cluster', dir, port, ...shards] : [dir, port];
  const child = spawn(binary, args, {
    cwd: dir, env: { PATH: process.env.PATH, ...env }, stdio: ['ignore', 'pipe', 'inherit']
  });
  const exited = once(child, 'exit');
  const clients = [];
  async function stop() {
    for (const client of clients) client.close();
    if (child.pid && child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
    servers.delete(stop);
    await exited;
  }
  servers.add(stop);
  const lines = createInterface({ input: child.stdout });
  const [address] = await Promise.race([
    once(lines, 'line', { signal: AbortSignal.timeout(10000) }),
    exited.then(() => { throw Error(name + ' exited before listening'); })
  ]);
  lines.close();
  child.stdout.resume();
  assert.match(address, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
  const connect = Service => {
    const client = new Service(address, grpc.credentials.createInsecure(), { 'grpc.enable_retries': 0 });
    clients.push(client);
    return client;
  };
  const cas = connect(ContentAddressableStorage), ac = connect(ActionCache), bs = connect(ByteStream);
  const rpc = (client, method) => body => promisify(client[method].bind(client))(
    { digestFunction: 1, ...body }, deadline());
  return {
    port: address.split(':')[1], stop, bs, query: rpc(bs, 'queryWriteStatus'),
    update: rpc(ac, 'updateActionResult'), get: rpc(ac, 'getActionResult'),
    write: rpc(cas, 'batchUpdateBlobs'), read: rpc(cas, 'batchReadBlobs'), find: rpc(cas, 'findMissingBlobs')
  };
}

const keys = items => items.map(item => item.digest);
async function batch(server, method, items, codes = items.map(() => OK)) {
  const request = method === 'write' ? { requests: items } : { digests: keys(items) };
  const { responses } = await server[method](request);
  assert.deepEqual(keys(responses), keys(items));
  assert.deepEqual(responses.map(r => r.status?.code ?? OK), codes);
  if (method === 'read') {
    for (const [i, r] of responses.entries()) {
      assert.equal(r.compressor, 0);
      assert.ok(r.data.equals(codes[i] === OK ? items[i].data : Buffer.alloc(0)));
    }
  }
}

async function missing(server, items, absent) {
  const { missingBlobDigests } = await server.find({ blobDigests: keys(items) });
  assert.deepEqual(missingBlobDigests, keys(absent));
}

const [left, right, partial, absent, retry] =
  ['left', 'right', 'partial', 'missing', 'two'].map(s => blob(Buffer.from(s)));
const data = Buffer.alloc((3 << 20) + 17);
for (let i = 0; i < data.length; i++) data[i] = (i * 31 + (i >>> 12)) & 255;
const large = blob(data);
const shard = item => parseInt(item.digest.hash.slice(0, 2), 16) % 2;
assert.deepEqual([left, right, partial, absent, retry, large].map(shard), [0, 1, 0, 1, 1, 1]);
const path = 'blobs/' + large.digest.hash + '/' + large.digest.sizeBytes;
const resourceName = 'uploads/' + randomUUID() + '/' + path;

function upload({ bs }) {
  return new Promise((resolve, reject) => {
    const call = bs.write(deadline(), (err, reply) => err ? reject(err) : resolve(reply));
    const width = 256 << 10;
    for (let offset = 0; offset < data.length; offset += width) {
      call.write({ resourceName: offset ? '' : resourceName, writeOffset: offset,
        data: data.subarray(offset, offset + width), finishWrite: offset + width >= data.length });
    }
    call.end();
  });
}

async function range({ bs }, readOffset = 0, readLimit = 0) {
  const end = readLimit ? Math.min(readOffset + readLimit, data.length) : data.length;
  let offset = readOffset;
  for await (const part of bs.read({ resourceName: path, readOffset, readLimit }, deadline())) {
    assert.ok(part.data.length > 0 && offset + part.data.length <= end);
    assert.ok(part.data.equals(data.subarray(offset, offset + part.data.length)));
    offset += part.data.length;
  }
  assert.equal(offset, end);
}

const action = { actionDigest: digest(Buffer.from('compile')) };
const actionResult = { outputFiles: [left, right].map((item, i) => ({ path: i + '.o', digest: item.digest })) };
async function checkAction(server) {
  const result = await server.get(action);
  assert.deepEqual(result.outputFiles.map(({ path, digest }) => ({ path, digest })), actionResult.outputFiles);
}

async function placement(owners, items) {
  for (const [i, owner] of owners.entries()) {
    const local = item => shard(item) === Math.floor(i / 3);
    await batch(owner, 'read', items, items.map(item => local(item) ? OK : NOT_FOUND));
    await missing(owner, [...items, large], [...items, large].filter(item => !local(item)));
    if (local(large)) await range(owner);
  }
}

async function rejectConfig(name, shards) {
  const dir = join(root, name);
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  const child = spawn(binary, ['cluster', dir, '0', ...shards],
    { cwd: dir, env: { PATH: process.env.PATH }, stdio: 'ignore', timeout: 10000, killSignal: 'SIGKILL' });
  const [code, signal] = await once(child, 'exit');
  assert.equal(signal, null);
  assert.equal(code, 1);
}

async function outage(cluster, owners) {
  const port = owners[3].port;
  await owners[3].stop();
  await batch(cluster, 'read', [right, left, right]);
  await range(cluster, 65533, 262151);
  await checkAction(cluster);
  await assert.rejects(cluster.find({ blobDigests: keys([right]) }), { code: UNAVAILABLE });
  await assert.rejects(cluster.query({ resourceName }), { code: UNAVAILABLE });
  await assert.rejects(cluster.update({ ...action, actionResult: { stdoutDigest: right.digest } }),
    { code: UNAVAILABLE });
  await checkAction(cluster);
  await assert.rejects(upload(cluster), { code: UNAVAILABLE });
  try {
    await batch(cluster, 'write', [retry], [UNAVAILABLE]);
  } catch (err) {
    if (err.code !== UNAVAILABLE) throw err;
  }
  owners[3] = await start('owner3', port);
  assert.equal(owners[3].port, port);
  await missing(owners[3], [right, retry], [retry]);
  // Wait for channel reconnection without hiding a premature success on retry.
  const until = Date.now() + 15000;
  for (;;) {
    try {
      await missing(cluster, [right, retry], [retry]);
      break;
    } catch (err) {
      if (err.code !== UNAVAILABLE || Date.now() >= until) throw err;
      await new Promise(resolve => setTimeout(resolve, 100));
    }
  }
  await batch(cluster, 'write', [retry]);
  await missing(cluster, [right, retry], []);
  await placement(owners, [left, right, partial, retry]);
}

async function repair(item, expected) {
  const args = ['repair', join(root, 'actions'), item.digest.hash, item.digest.sizeBytes];
  const command = promisify(execFile)(binary, args, {
    cwd: root, env: { PATH: process.env.PATH }, timeout: 20000, killSignal: 'SIGKILL', maxBuffer: 4096
  });
  if (expected === null) {
    await assert.rejects(command, { code: 1 });
  } else {
    const { stdout } = await command;
    assert.equal(stdout.trim(), 'repaired=' + expected);
  }
}

async function waitForReplica(cluster, probe) {
  const until = Date.now() + 15000;
  for (;;) {
    try {
      await missing(cluster, [probe], []);
      return;
    } catch (err) {
      if (err.code !== UNAVAILABLE || Date.now() >= until) throw err;
      await new Promise(resolve => setTimeout(resolve, 100));
    }
  }
}

async function partialCommit(cluster, owners) {
  const item = blob(Buffer.from('delta'));
  assert.equal(shard(item), 1);
  const port = owners[5].port;
  await owners[5].stop();
  await assert.rejects(cluster.write({ requests: [item] }), { code: UNAVAILABLE });
  for (const owner of owners.slice(3, 5)) await batch(owner, 'read', [item]);

  owners[5] = await start('owner5', port);
  await batch(owners[5], 'read', [item], [NOT_FOUND]);
  await waitForReplica(cluster, right);
  await batch(cluster, 'read', [item]);
  await missing(cluster, [item], [item]);
  await assert.rejects(cluster.update({ ...action, actionResult: { stdoutDigest: item.digest } }),
    { code: grpc.status.FAILED_PRECONDITION });
  await checkAction(cluster);

  await batch(cluster, 'write', [item]);
  await missing(cluster, [item], []);
  for (const owner of owners.slice(3)) await batch(owner, 'read', [item]);
  await checkAction(cluster);
}

async function corruptReplicas(cluster, owners) {
  const { DATA_LOSS } = grpc.status;
  for (const i of [3, 4, 5]) {
    const port = owners[i].port;
    await owners[i].stop();
    // Locate known plaintext in this stopped fixture, independent of its index.
    const path = join(root, 'owner' + i, 'payload.v1.seg');
    const segment = readFileSync(path);
    for (const prefix of [right.data, data.subarray(0, 64)]) {
      const offset = segment.indexOf(prefix);
      assert.ok(offset >= 0);
      segment[offset] ^= 1;
    }
    writeFileSync(path, segment);
    owners[i] = await start('owner' + i, port);
    await batch(owners[i], 'read', [right], [DATA_LOSS]);
    await assert.rejects(range(owners[i]), { code: DATA_LOSS });
    await waitForReplica(cluster, retry);
    if (i === 3 || i === 5) {
      await repair(right, null);
      await repair(large, null);
      assert.ok(readFileSync(path).equals(segment), 'repair changed a corrupt replica');
    }
    if (i < 5) {
      await batch(cluster, 'read', [left, right]);
      await range(cluster);
      await checkAction(cluster);
    }
  }
  await batch(cluster, 'read', [right, left], [DATA_LOSS, OK]);
  await assert.rejects(cluster.get(action), { code: DATA_LOSS });
  // Even an unaffected range must fail without emitting a single unverified byte.
  await assert.rejects(async () => {
    const stream = cluster.bs.read({ resourceName: path, readOffset: 512, readLimit: 32 }, deadline());
    for await (const part of stream) assert.fail('unexpected frame length ' + part.data.length);
  }, { code: DATA_LOSS });
}

async function run() {
  const owners = [];
  for (let i = 0; i < 6; i++) owners.push(await start('owner' + i));
  const ports = owners.map(o => o.port);
  const shards = [ports.slice(0, 3).join(','), ports.slice(3).join(',')];
  await rejectConfig('invalid', [shards[0], shards[0]]);
  let cluster = await start('actions', '0', shards);

  // A router must reject recursive forwarding and owners allowed to evict.
  const evicting = await start('retaining', '0', [], { FORGE_RETENTION: 'fifo' });
  for (const [name, port] of [['recursive', cluster.port], ['unsafe', evicting.port]]) {
    const invalid = await start(name, '0', [[port, ports[1], ports[2]].join(',')]);
    await assert.rejects(invalid.write({ requests: [partial] }), { code: grpc.status.FAILED_PRECONDITION });
    await invalid.stop();
  }
  await evicting.stop();
  for (const owner of owners) await missing(owner, [partial], [partial]);

  // Two online owners are insufficient for FindMissing even when a read can hit.
  for (const owner of owners.slice(0, 2)) await batch(owner, 'write', [partial]);
  await missing(cluster, [partial], [partial]);
  await batch(cluster, 'read', [partial]);
  await repair(partial, 1);
  await repair(partial, 0);
  for (const owner of owners.slice(0, 3)) await batch(owner, 'read', [partial]);
  await missing(cluster, [partial], []);
  await repair(absent, null);
  for (const owner of owners.slice(3)) await batch(owner, 'read', [absent], [NOT_FOUND]);

  const bad = { ...absent, data: Buffer.alloc(absent.data.length) };
  await batch(cluster, 'write', [right, bad, left, right, partial],
    [OK, INVALID_ARGUMENT, OK, OK, OK]);
  await batch(cluster, 'read', [left, absent, right, left, partial],
    [OK, NOT_FOUND, OK, OK, OK]);
  const malformed = { digest: { hash: 'invalid', sizeBytes: '1' } };
  await batch(cluster, 'read', [right, malformed, left], [OK, INVALID_ARGUMENT, OK]);
  await missing(cluster, [right, absent, left, partial], [absent]);
  await cluster.update({ ...action, actionResult });
  await checkAction(cluster);

  await assert.rejects(cluster.query({ resourceName }), { code: NOT_FOUND });
  await upload(owners[3]);
  await assert.rejects(cluster.query({ resourceName }), { code: NOT_FOUND });
  assert.equal((await upload(cluster)).committedSize, large.digest.sizeBytes);
  const status = await cluster.query({ resourceName });
  assert.equal(status.complete, true);
  assert.equal(status.committedSize, large.digest.sizeBytes);
  await range(cluster);
  await range(cluster, 65533, 262151);
  await range(cluster, data.length - 7, 64);
  await placement(owners, [left, right, partial]);
  await outage(cluster, owners);
  await partialCommit(cluster, owners);

  await cluster.stop();
  const marker = join(root, 'actions', 'placement.v1');
  const original = readFileSync(marker);
  const damaged = Buffer.from(original);
  damaged[damaged.length - 2] ^= 1;
  writeFileSync(marker, damaged);
  await repair(left, null);
  await rejectConfig('actions', shards);
  writeFileSync(marker, original);
  await rejectConfig('actions', [...shards].reverse());
  cluster = await start('actions', '0', shards);
  await checkAction(cluster);
  await batch(cluster, 'read', [retry, left, right]);
  await range(cluster);
  await corruptReplicas(cluster, owners);
}

function stopAll() {
  return Promise.all([...servers].map(stop => stop()));
}
process.on('exit', stopAll);
for (const event of ['SIGINT', 'SIGTERM']) process.once(event, () => process.exit(1));
try {
  await run();
  console.log('Verified sharded replication, action closure, degraded reads and recovery');
} finally {
  await stopAll();
  rmSync(root, { recursive: true, force: true });
}
