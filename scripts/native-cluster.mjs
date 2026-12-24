// Verify placement through independent owner endpoints, never cluster metadata.
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { closeSync, constants, cpSync, mkdirSync, mkdtempSync, openSync, readFileSync, rmSync, writeFileSync, writeSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { blob, digest } from './lib/native-store.mjs';

const closedOutput = process.argv[3] === '--closed-output';
assert.ok(process.argv.length === 3 || (process.argv.length === 4 && closedOutput),
  'Usage: node scripts/native-cluster.mjs BINARY [--closed-output]');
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
  const [line] = await Promise.race([
    once(lines, 'line', { signal: AbortSignal.timeout(10000) }),
    exited.then(() => { throw Error(name + ' exited before listening'); })
  ]);
  lines.close();
  child.stdout.resume();
  const [address, dashboard] = line.split(' inventory=');
  if (env.FORGE_INVENTORY_PORT) assert.match(dashboard, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
  else assert.equal(dashboard, undefined);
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
    name, dashboard, port: address.split(':')[1], stop, bs, query: rpc(bs, 'queryWriteStatus'),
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

function rebuild(port, destination, sources = ['owner5', 'owner4']) {
  const dir = join(root, destination);
  mkdirSync(dir, { mode: 0o700 });
  const args = ['rebuild', join(root, 'actions'), port, ...sources.map(s => join(root, s)), dir];
  return promisify(execFile)(binary, args, {
    cwd: root, env: { PATH: process.env.PATH }, timeout: 30000, killSignal: 'SIGKILL', maxBuffer: 4096
  });
}

async function replaceMember(cluster, owners, shards) {
  // Reuse the router port so an ephemeral bind cannot claim an offline peer's port.
  const routerPort = cluster.port;
  const restart = () => start('actions', routerPort, shards);
  const port = owners[3].port;
  const [a, b, probe] = ['withdrawn', 'east', 'new'].map(s => blob(Buffer.from(s)));
  assert.deepEqual([a, b, probe].map(shard), [1, 1, 1]);
  await cluster.stop();
  await owners[3].stop();
  cluster = await restart();
  await checkAction(cluster);
  await range(cluster);
  await cluster.stop();

  // A live but unrecognized listener must never receive the mutation.
  async function rejectVolume(name) {
    const impostor = await start(name, port);
    const router = await restart();
    await assert.rejects(router.write({ requests: [probe] }), { code: UNAVAILABLE });
    await batch(impostor, 'read', [probe], [NOT_FOUND]);
    await batch(router, 'read', [right]);
    await checkAction(router);
    await range(router);
    await router.stop();
    await impostor.stop();
  }
  await rejectVolume('wrong-volume');

  // Each source holds one unique partial write. Rebuilding either source
  // alone, or intersecting them, would silently lose recoverable content.
  await batch(owners[4], 'write', [a]);
  await batch(owners[5], 'write', [b]);
  cluster = await restart();
  await owners[4].stop();
  await owners[5].stop();
  await assert.rejects(rebuild(port, 'locked-actions'), { code: 1 });
  await cluster.stop();
  owners[4] = await start('owner4', owners[4].port);
  await assert.rejects(rebuild(port, 'locked-source'), { code: 1 });
  await owners[4].stop();
  await assert.rejects(rebuild(port, 'wrong-source', ['owner3', 'owner5']), { code: 1 });

  // Exercise the original mapping again after the failed attempts.
  for (const i of [3, 4, 5]) owners[i] = await start('owner' + i, owners[i].port);
  cluster = await restart();
  await missing(cluster, [right, a, b], [a, b]);
  await checkAction(cluster);
  await cluster.stop();
  for (const i of [3, 4, 5]) await owners[i].stop();

  await rebuild(port, 'replacement');
  for (const i of [4, 5]) owners[i] = await start('owner' + i, owners[i].port);
  await rejectVolume('owner3');
  owners[3] = await start('replacement', port);
  await batch(owners[3], 'read', [right, retry, a, b]);
  await range(owners[3]);
  cluster = await restart();
  await missing(cluster, [right, a, b], [a, b]);
  await batch(cluster, 'write', [a, b, probe]);
  await missing(cluster, [a, b, probe], []);
  for (const owner of owners.slice(3)) await batch(owner, 'read', [a, b, probe]);
  await checkAction(cluster);
  await range(cluster);
  return cluster;
}

async function corruptReplicas(cluster, owners) {
  const { DATA_LOSS } = grpc.status;
  for (const i of [3, 4, 5]) {
    const port = owners[i].port;
    await owners[i].stop();
    // Locate known plaintext in this stopped fixture, independent of its index.
    const path = join(root, owners[i].name, 'payload.v1.seg');
    const segment = readFileSync(path);
    for (const prefix of [right.data, data.subarray(0, 64)]) {
      const offset = segment.indexOf(prefix);
      assert.ok(offset >= 0);
      segment[offset] ^= 1;
    }
    writeFileSync(path, segment);
    owners[i] = await start(owners[i].name, port);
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
  // First enrollment needs every owner. A copy on another port is not a new member.
  await owners[0].stop();
  await rejectConfig('actions', shards);
  cpSync(join(root, 'owner0'), join(root, 'clone'), { recursive: true });
  owners[0] = await start('owner0', ports[0]);
  const clone = await start('clone');
  await rejectConfig('duplicate', [[ports[0], clone.port, ports[2]].join(',')]);
  await clone.stop();
  // Failed first discovery left only a base layout. A rejected retry must
  // never enroll identities for a different configuration.
  await rejectConfig('actions', [...shards].reverse());
  assert.throws(() => readFileSync(join(root, 'actions', 'members.v1')), { code: 'ENOENT' });
  let cluster = await start('actions', '0', shards);

  // A router must reject recursive forwarding and owners allowed to evict.
  const evicting = await start('retaining', '0', [], { FORGE_RETENTION: 'fifo' });
  for (const [name, port] of [['recursive', cluster.port], ['unsafe', evicting.port]]) {
    await rejectConfig(name, [[port, ports[1], ports[2]].join(',')]);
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
  const membership = join(root, 'actions', 'members.v1');
  const enroll = () => promisify(execFile)(binary, ['enroll', join(root, 'actions')],
    { env: { PATH: process.env.PATH }, timeout: 15000 });
  await assert.rejects(enroll(), { code: 1 });
  const accepted = readFileSync(membership);
  writeFileSync(membership, Buffer.alloc(8));
  await rejectConfig('actions', shards);
  await assert.rejects(enroll(), { code: 1 });
  // A recorded action authority cannot be enrolled a second time.
  rmSync(membership);
  await rejectConfig('actions', shards);
  await assert.rejects(enroll(), error => error.code === 1 &&
    error.stderr.includes('missing previously accepted membership'));
  writeFileSync(membership, accepted, { flag: 'wx' });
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
  cluster = await replaceMember(cluster, owners, shards);
  await corruptReplicas(cluster, owners);
}

async function mirrorRestarts() {
  const owners = [];
  for (let i = 0; i < 3; i++) owners.push(await start('restart-' + i));
  const ports = owners.map(o => o.port);
  const restart = port => start('restart-actions', port, [ports.join(',')], { FORGE_MIRROR_ACKS: '2' });
  let router = await restart('0');
  await owners[0].stop();
  await batch(router, 'write', [left, right, left]);
  // Simulate a disconnected upload after two commits but before durable
  // repair enrollment. Status must not turn an unacknowledged prefix into
  // a completed upload with no recovery work.
  await upload(owners[1]);
  await upload(owners[2]);
  await assert.rejects(router.query({ resourceName }), { code: NOT_FOUND });
  assert.equal((await upload(router)).committedSize, large.digest.sizeBytes);
  const committed = [left, right, large];
  await missing(router, committed, []);
  const status = await router.query({ resourceName });
  assert.equal(status.complete, true);
  assert.equal(status.committedSize, large.digest.sizeBytes);
  await router.update({ ...action, actionResult });
  await checkAction(router);
  for (const owner of owners.slice(1)) {
    await batch(owner, 'read', [left, right]);
    await range(owner);
  }

  await owners[1].stop();
  try {
    await batch(router, 'write', [retry], [UNAVAILABLE]);
  } catch (err) {
    if (err.code !== UNAVAILABLE) throw err;
  }
  await assert.rejects(upload(router), { code: UNAVAILABLE });
  await assert.rejects(router.find({ blobDigests: keys(committed) }), { code: UNAVAILABLE });
  await assert.rejects(router.query({ resourceName }), { code: UNAVAILABLE });
  await batch(router, 'read', [left, right]);
  await range(router);

  // Kill the router while the first member is still absent. No client reads,
  // retries or administrative repairs may drive recovery after this restart.
  await router.stop();
  owners[1] = await start('restart-1', ports[1]);
  router = await restart(router.port);
  owners[0] = await start('restart-0', ports[0]);
  const until = Date.now() + 30000;
  for (;;) {
    const { missingBlobDigests } = await owners[0].find({ blobDigests: keys(committed) });
    assert.ok(Date.now() <= until, 'returning mirror was not repaired within 30 seconds');
    if (!missingBlobDigests.length) break;
    await new Promise(resolve => setTimeout(resolve, 200));
  }
  await batch(owners[0], 'read', [left, right]);
  await range(owners[0]);
  await checkAction(router);
}

async function mirrorReads() {
  const owners = [];
  for (let i = 0; i < 3; i++) {
    owners.push(await start('mirror' + i, '0', [], { FORGE_INVENTORY_PORT: '0' }));
  }
  const router = await start('rotating', '0', [owners.map(o => o.port).join(',')]);
  await batch(router, 'write', [left]);

  // Observe each RPC at the owners. A balanced total alone could hide fanout
  // or a burst sent to the same replica before moving to the next one.
  const counts = metric => Promise.all(owners.map(async ({ dashboard }) => {
    const response = await fetch('http://' + dashboard + '/metrics', { signal: AbortSignal.timeout(5000) });
    assert.equal(response.status, 200);
    const line = (await response.text()).split('\n').find(s => s.startsWith(metric + ' '));
    assert.ok(line, metric);
    return Number(line.slice(metric.length + 1));
  }));
  async function rotation(metric, read) {
    let previous = await counts(metric);
    const attempts = [];
    for (let i = 0; i < 6; i++) {
      await read();
      const current = await counts(metric);
      const delta = current.map((n, j) => n - previous[j]);
      attempts.push(delta.indexOf(1));
      assert.deepEqual(delta.sort(), [0, 0, 1]);
      previous = current;
    }
    assert.deepEqual(attempts.slice(0, 3).sort(), [0, 1, 2]);
    assert.deepEqual(attempts.slice(3), attempts.slice(0, 3));
  }
  async function stream(item, allowData = true) {
    const resourceName = 'blobs/' + item.digest.hash + '/' + item.digest.sizeBytes;
    let offset = 0;
    for await (const { data } of router.bs.read({ resourceName }, deadline())) {
      assert.ok(allowData && data.length && data.equals(item.data.subarray(offset, offset + data.length)));
      offset += data.length;
    }
    assert.equal(offset, item.data.length);
  }
  await rotation('forge_cache_batch_read_blobs_calls_total{outcome="ok"}', () => batch(router, 'read', [left]));
  await rotation('forge_cache_bytestream_reads_total{role="origin"}', () => stream(left));

  // The only valid copy is behind both a missing object and a stopped owner.
  await batch(owners[2], 'write', [partial]);
  await owners[0].stop();
  for (let i = 0; i < 3; i++) {
    await batch(router, 'read', [partial]);
    await stream(partial);
  }
  owners[0] = await start('mirror0', owners[0].port);
  await owners[2].stop();
  const file = join(root, 'mirror2', 'payload.v1.seg');
  const segment = readFileSync(file);
  const offset = segment.indexOf(partial.data);
  assert.ok(offset >= 0);
  segment[offset] ^= 1;
  writeFileSync(file, segment);
  owners[2] = await start('mirror2', owners[2].port);
  await waitForReplica(router, left);
  // Two misses must not hide a corrupt copy, regardless of starting peer.
  for (let i = 0; i < 3; i++) {
    await batch(router, 'read', [partial], [grpc.status.DATA_LOSS]);
    await assert.rejects(stream(partial, false), { code: grpc.status.DATA_LOSS });
  }
}

function fillReportPipe(path) {
  const filler = openSync(path, constants.O_WRONLY | constants.O_NONBLOCK);
  try {
    const block = Buffer.alloc(4096);
    for (const bytes of [block, block.subarray(0, 1)]) {
      let written = 0;
      while (written < (4 << 20)) {
        try {
          written += writeSync(filler, bytes);
        } catch (error) {
          if (error.code !== 'EAGAIN') throw error;
          break;
        }
      }
      assert.ok(written < (4 << 20), 'fixture pipe did not fill within 4 MiB');
    }
  } finally {
    closeSync(filler);
  }
}

async function expectClosedReport(args, pattern, whileBlocked) {
  const path = join(root, 'report-' + randomUUID());
  await promisify(execFile)('mkfifo', [path], { timeout: 10000 });
  // Keep a full pipe unread during the lock probe. For report-only
  // failures close the sole reader before spawning to force EPIPE.
  const reader = openSync(path, constants.O_RDONLY | constants.O_NONBLOCK);
  let writer;
  let reading = true;
  const closeReader = () => {
    if (reading) closeSync(reader);
    reading = false;
  };
  let child;
  try {
    writer = openSync(path, constants.O_WRONLY);
    if (whileBlocked) fillReportPipe(path);
    else closeReader();
    child = spawn(binary, args, {
      cwd: root, env: { PATH: process.env.PATH }, stdio: ['ignore', writer, 'pipe']
    });
  } catch (error) {
    closeReader();
    throw error;
  } finally {
    if (writer !== undefined) closeSync(writer);
    rmSync(path);
  }
  const closed = once(child, 'close');
  let stderr = '';
  child.stderr.on('data', bytes => { stderr = (stderr + bytes.toString()).slice(-4096); });
  function stop() {
    if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
    return closed;
  }
  servers.add(stop);
  const timer = setTimeout(stop, 30000);
  const probe = new AbortController();
  try {
    if (whileBlocked) {
      await Promise.race([
        whileBlocked(probe.signal),
        closed.then(status => assert.fail(`maintenance exited with ${status} before the lock probe: ${stderr}`))
      ]);
      assert.equal(child.exitCode, null, 'maintenance command exited while its report pipe was full');
      assert.equal(child.signalCode, null);
      closeReader();
    }
    assert.deepEqual(await closed, [1, null], stderr);
    assert.match(stderr, /BrokenPipe|Broken pipe/);
    assert.match(stderr, pattern);
  } finally {
    clearTimeout(timer);
    probe.abort();
    closeReader();
    await stop();
    servers.delete(stop);
  }
}

async function verifyPublishedLocks(dir, generation, port, owners, signal) {
  const deadline = performance.now() + 10000;
  let lastError;
  do {
    try {
      // Reclaim preview takes the same placement, action and owner locks.
      const { stdout } = await promisify(execFile)(binary, [
        'reclaim', 'preview', dir, String(generation), port, '1', 'start', ...owners
      ], { cwd: root, env: { PATH: process.env.PATH }, timeout: 2000, killSignal: 'SIGKILL', maxBuffer: 4096, signal });
      assert.match(stdout, new RegExp('mode=preview generation=' + generation + '\\b'));
      return;
    } catch (error) {
      if (error.code !== 1 || !/would\s*block|resource temporarily unavailable|membership generation changed/i.test(error.stderr)) {
        throw error;
      }
      lastError = error.stderr.trim();
    }
  } while (performance.now() < deadline);
  assert.fail(`could not acquire every cluster lock while maintenance output was blocked: ${lastError}`);
}

async function growth(live) {
  const prefix = live ? 'live-' : '';
  const name = prefix + 'growth-actions';
  const env = live ? { FORGE_PREFILL_SOURCE: '1' } : {};
  const owners = [];
  for (let i = 0; i < 6; i++) owners.push(await start(prefix + 'growth-' + i, '0', [], env));
  const sources = owners.map(o => join(root, o.name));
  const ports = owners.map(o => o.port);
  const shards = [ports.slice(0, 3).join(','), ports.slice(3).join(',')];
  let router = await start(name, '0', shards);

  // Independent Python vectors for 1:1 -> 1:1:2. Sort all 16-bit buckets
  // of each parity by SplitMix64((3 << 32) | id), keep the lowest 16384.
  // FNV-1a over the resulting 65536 group bytes is b6558d1f74b01ff9.
  const [beta, south, alpha, delta, west, fresh] =
    ['beta', 'south', 'alpha', 'delta', 'west', 'new'].map(s => blob(Buffer.from(s)));
  const before = [left, right, beta, south, partial, retry];
  const after = [alpha, delta, west, fresh];
  const late = blob(Buffer.from('three')); // Bucket 23435 moves from group 1 to 2.
  if (live) before.push(late);
  const all = [...before, ...after];
  assert.deepEqual(all.map(x => Buffer.from(x.digest.hash, 'hex').readUInt16LE()),
    [3894, 1063, 20212, 43565, 13464, 50239, ...(live ? [23435] : []), 54158, 19023, 42870, 20497]);
  await batch(router, 'write', [left, right, beta, south]);
  const outputs = [left, right, beta, south].map((item, i) => ({ path: i + '.o', digest: item.digest }));
  await router.update({ ...action, actionResult: { outputFiles: outputs } });
  // Only one survivor in each old group has these moving objects.
  await batch(owners[2], 'write', [partial]);
  await batch(owners[4], 'write', [retry]);
  await missing(router, before, live ? [partial, retry, late] : [partial, retry]);

  // Reserve distinct candidate ports while all original listeners are up.
  const scratch = [];
  for (let i = 0; i < 3; i++) scratch.push(await start(prefix + 'scratch-' + i));
  const added = scratch.map(o => o.port);
  await Promise.all(scratch.map(o => o.stop()));
  function destinations(label) {
    const dirs = added.map((_, i) => join(root, prefix + label + i));
    for (const dir of dirs) mkdirSync(dir, { mode: 0o700 });
    return dirs;
  }
  const targets = destinations('added-');
  const transferArgs = (command, weight, args, dirs) => [
    command, join(root, name), String(weight), added.join(','), ...args, ...dirs
  ];
  const transfer = (command, weight, args, dirs) => promisify(execFile)(
    binary, transferArgs(command, weight, args, dirs),
    { cwd: root, env: { PATH: process.env.PATH }, timeout: 30000, killSignal: 'SIGKILL', maxBuffer: 4096 }
  );
  if (live) {
    async function prefill(limit, count) {
      const [{ stdout }] = await Promise.all([
        transfer('prefill', 2, [String(limit)], targets),
        batch(router, 'read', [left, right, beta, south]),
        router.get(action)
      ]);
      const match = /^copied=(\d+) logical_bytes=(\d+)\b/.exec(stdout);
      assert.ok(match, stdout);
      assert.equal(Number(match[1]), count);
      return Number(match[2]);
    }
    const first = await prefill(1, 1);
    assert.ok([beta, south, partial, retry].some(item => item.data.length === first));
    assert.equal(first + await prefill(8, 3), 19);
    assert.equal(await prefill(8, 0), 0);
    // The old placement remains authoritative until offline cutover.
    await batch(router, 'write', [late]);
    for (const owner of owners.slice(3)) await batch(owner, 'read', [late]);
    await missing(router, before, [partial, retry]);
  }
  if (!live) {
    // Default owners do not expose the migration inventory.
    await assert.rejects(transfer('prefill', 2, ['8'], destinations('disabled-')), { code: 1 });
  }
  const command = live ? 'finish-growth' : 'grow';
  await router.stop();
  await Promise.all(owners.slice(1).map(o => o.stop()));
  await assert.rejects(transfer(command, 2, sources, live ? targets : destinations('locked-')), { code: 1 });
  await owners[0].stop();
  if (live) {
    await assert.rejects(transfer(command, 1, sources, targets), { code: 1 });
    await assert.rejects(transfer(command, 2, sources, [...targets].reverse()), { code: 1 });
    const wrong = [join(root, scratch[0].name), ...sources.slice(1)];
    await assert.rejects(transfer(command, 2, wrong, targets), { code: 1 });
  } else {
    await assert.rejects(transfer(command, 0, sources, destinations('invalid-')), { code: 1 });
    const reordered = [sources[1], sources[0], ...sources.slice(2)];
    await assert.rejects(transfer(command, 2, reordered, destinations('reordered-')), { code: 1 });
    const missing = [...sources.slice(0, 5), join(root, 'absent')];
    await assert.rejects(transfer(command, 2, missing, destinations('missing-')), { code: 1 });
  }
  const plan = () => promisify(execFile)(binary, ['plan-growth', join(root, name), '2']);
  assert.match((await plan()).stdout, /generation=1 weights=\[1, 1, 2\] moved_buckets=32768 total_buckets=65536 from_groups=\[16384, 16384\]/);
  if (closedOutput) {
    await expectClosedReport(transferArgs(command, 2, sources, targets),
      new RegExp(command + ' committed generation 2.*inspect-cluster'),
      signal => verifyPublishedLocks(join(root, name), 2, ports[0], [...sources, ...targets], signal));
    await expectClosedReport(['inspect-cluster', join(root, name)], /BrokenPipe/);
    await expectClosedReport(['plan-growth', join(root, name), '2'], /BrokenPipe/);
  } else {
    const { stdout } = await transfer(command, 2, sources, targets);
    assert.match(stdout, live
      ? /generation=2 scanned_entries=17 moved_objects=5 logical_bytes=24 copies=3 caught_up=1\b/
      : /generation=2 scanned_entries=14 moved_objects=4 logical_bytes=19 copies=3/);
  }
  assert.match((await plan()).stdout, /generation=2 weights=\[1, 1, 2, 2\]/);

  for (const [i, port] of [...ports, ...added].entries()) {
    owners[i] = await start(prefix + (i < 6 ? 'growth-' + i : 'added-' + (i - 6)), port);
  }
  await rejectConfig(name, shards);
  const inspect = await promisify(execFile)(binary, ['inspect-cluster', join(root, name)]);
  assert.match(inspect.stdout, /^generation=2\n/);
  assert.equal(inspect.stdout.trim().split('\n')[3],
    'group=2 ports=' + added.join(',') + ' weight=2 buckets=32768');
  // Each string lists owner indices expected to hold the matching object.
  // Historical copies stay put. Only new writes use the new group exclusively.
  const replicas = ['012', '345', '012678', '345678', '2678', '4678', ...(live ? ['345678'] : []), '012', '345', '678', '678'];
  const nextAction = { actionDigest: digest(Buffer.from('link-after-growth')) };
  for (const first of [true, false]) {
    router = await start(name, '0', [...shards, added.join(',')]);
    await missing(router, before, []);
    await batch(router, 'read', before);
    const result = await router.get(action);
    assert.deepEqual(result.outputFiles.map(({ path, digest }) => ({ path, digest })), outputs);
    if (first) {
      await batch(router, 'write', after);
      await router.update({ ...nextAction, actionResult: {
        outputFiles: [{ path: 'linked', digest: fresh.digest }], stdoutDigest: alpha.digest
      } });
    }
    const linked = await router.get(nextAction);
    assert.deepEqual(linked.outputFiles[0].digest, fresh.digest);
    assert.deepEqual(linked.stdoutDigest, alpha.digest);
    await batch(router, 'read', after);
    for (const [i, owner] of owners.entries()) {
      await batch(owner, 'read', all, replicas.map(ids => ids.includes(String(i)) ? OK : NOT_FOUND));
    }
    await router.stop();
  }
  if (live) return;
  // Rebuilding an old group discards its historical, now off-shard copies.
  // Rebuilding the added group must still recognize the expanded layout.
  for (const index of [0, 6]) {
    const group = owners.slice(index, index + 3);
    const stopped = closedOutput ? [...owners.entries()] : group.map((owner, i) => [index + i, owner]);
    await Promise.all(stopped.map(([, owner]) => owner.stop()));
    const dest = 'grown-replacement-' + index;
    mkdirSync(join(root, dest), { mode: 0o700 });
    const rebuildArgs = ['rebuild', join(root, name), group[0].port,
      ...group.slice(1).map(o => join(root, o.name)), join(root, dest)];
    if (closedOutput) {
      const generation = index === 0 ? 3 : 4;
      const committedDirs = owners.map((owner, i) => join(root, i === index ? dest : owner.name));
      await expectClosedReport(rebuildArgs, new RegExp('rebuild committed generation ' + generation + '.*inspect-cluster'),
        signal => verifyPublishedLocks(join(root, name), generation, group[0].port, committedDirs, signal));
      const { stdout } = await promisify(execFile)(binary, ['inspect-cluster', join(root, name)]);
      assert.ok(stdout.startsWith(`generation=${generation}\n`));
    } else {
      await promisify(execFile)(binary, rebuildArgs, { timeout: 30000 });
    }
    for (const [i, old] of stopped) {
      owners[i] = await start(i === index ? dest : old.name, old.port);
    }
    const expected = index ? [beta, south, partial, retry, west, fresh] : [left, alpha];
    await batch(owners[index], 'read', all, all.map(x => expected.includes(x) ? OK : NOT_FOUND));
  }
  router = await start(name, '0', [...shards, added.join(',')]);
  await batch(router, 'read', all);
  await missing(router, all, []);
  const recovered = await router.get(action);
  assert.deepEqual(recovered.outputFiles.map(({ path, digest }) => ({ path, digest })), outputs);
  const linked = await router.get(nextAction);
  assert.deepEqual(linked.outputFiles[0].digest, fresh.digest);
  assert.deepEqual(linked.stdoutDigest, alpha.digest);
  await router.stop();
}

function stopAll() {
  return Promise.all([...servers].map(stop => stop()));
}
process.on('exit', stopAll);
for (const event of ['SIGINT', 'SIGTERM']) process.once(event, () => process.exit(1));
try {
  if (!closedOutput) {
    await mirrorRestarts();
    await stopAll();
    await mirrorReads();
    await stopAll();
    await run();
    await stopAll();
  }
  await growth(false);
  await stopAll();
  await growth(true);
  console.log(closedOutput
    ? 'Verified growth and rebuild recovery after closed command output'
    : 'Verified mirror restart recovery, read rotation, replication, actions, member identity, rebuild, growth and prefill');
} finally {
  await stopAll();
  rmSync(root, { recursive: true, force: true });
}
