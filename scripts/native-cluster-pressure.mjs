// Two healthy peers can commit before the last peer returns a storage error.
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, statSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { blob } from './lib/native-store.mjs';

const [, , binaryPath, ...options] = process.argv;
assert.ok(binaryPath && (options.length === 0 || (options.length === 1 && options[0] === '--quota-only')),
  'Usage: node scripts/native-cluster-pressure.mjs PATH_TO_BINARY [--quota-only]');
const binary = resolve(binaryPath);
process.env.no_grpc_proxy = '127.0.0.1';
const defs = loader.loadSync([
  'build/bazel/remote/execution/v2/remote_execution.proto', 'google/bytestream/bytestream.proto'
], { includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true });
const proto = grpc.loadPackageDefinition(defs);
const { ContentAddressableStorage } = proto.build.bazel.remote.execution.v2;
const { ByteStream } = proto.google.bytestream;
const { OK, INTERNAL, NOT_FOUND, RESOURCE_EXHAUSTED, UNAVAILABLE, DEADLINE_EXCEEDED } = grpc.status;
const deadline = () => ({ deadline: Date.now() + 9000 });
const env = {
  PATH: process.env.PATH,
  FORGE_MAX_BYTES: String(8 << 20),
  FORGE_MAX_OBJECTS: '32',
  FORGE_MAX_PARTS: '128',
};

const chunk = 256 << 10;
const prefix = blob(Buffer.concat(Array.from({ length: 9 }, (_, i) => Buffer.alloc(chunk, i + 1))));
const denied = [blob(Buffer.alloc(chunk, 20)), blob(Buffer.alloc(chunk, 22))];
const shard = ({ digest }) => Number.parseInt(digest.hash.slice(0, 2), 16) % 2;
assert.deepEqual([prefix, ...denied].map(shard), [1, 1, 1]);
function onShard(name, group) {
  for (let salt = 0; salt < 64; salt++) {
    const item = blob(Buffer.from(name + '-' + salt));
    if (shard(item) === group) return item;
  }
  assert.fail('fixture could not form a digest for group ' + group);
}
const healthy = ['seed', 'batch', 'stream', 'mixed-batch', 'mixed-stream']
  .map(name => onShard('independent-' + name, 0));
const mixedDenied = ['batch', 'stream'].map(name => onShard('combined-refusal-' + name, 1));
const offline = onShard('transport-control', 1);
const partial = Buffer.concat([prefix.data, denied[0].data.subarray(0, chunk / 2)]);
const digests = items => items.map(item => item.digest);
const resource = item => 'blobs/' + item.digest.hash + '/' + item.digest.sizeBytes;
const uploadName = item => 'uploads/cluster-pressure/' + resource(item);
const limitFileSize = `
import os, resource, signal, sys
limit = int(sys.argv[1])
resource.setrlimit(resource.RLIMIT_FSIZE, (limit, limit))
signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
os.execv(sys.argv[2], sys.argv[2:])
`;

async function start(dir, fixture, signal, port, peers, fault) {
  signal.throwIfAborted();
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  const router = peers.length > 0;
  const args = router ? [binary, 'cluster', dir, port, ...peers] : [binary, dir, port];
  const program = fault === 'fsize' ? ['python3', '-c', limitFileSize, String(partial.length), ...args] : args;
  const child = spawn(program[0], program.slice(1), { cwd: dir, stdio: ['ignore', 'pipe', 'inherit'],
    env: { ...env, FORGE_MIRROR_ACKS: router ? '2' : undefined,
      FORGE_MAX_BYTES: fault === 'quota' ? String(prefix.data.length) : env.FORGE_MAX_BYTES }
  });
  let spawnError;
  child.once('error', error => { spawnError = error; });
  const closed = new Promise(resolve => child.once('close', (code, signal) => resolve({ code, signal })));
  const clients = [];
  let stopping;
  async function terminate() {
    for (const client of clients) client.close();
    if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
    const outcome = await Promise.race([closed, delay(3000, null, { ref: false })]);
    if (outcome === null) {
      child.stdout.destroy();
      child.unref();
      throw new Error(dir + ' did not exit after SIGKILL');
    }
    return outcome;
  }
  const stop = () => stopping ??= terminate();
  fixture.add(stop);
  const lines = createInterface({ input: child.stdout });
  try {
    const [address] = await Promise.race([
      once(lines, 'line', { signal: AbortSignal.timeout(10000) }),
      closed.then(({ code, signal }) => { throw spawnError ?? new Error(dir + ' exited: ' + (signal ?? code)); })
    ]);
    signal.throwIfAborted();
    assert.match(address, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
    const actualPort = address.split(':')[1];
    if (port !== '0') assert.equal(actualPort, port);
    const connect = Service => {
      const client = new Service(address, grpc.credentials.createInsecure(), { 'grpc.enable_retries': 0 });
      clients.push(client);
      return client;
    };
    const cas = connect(ContentAddressableStorage), bs = connect(ByteStream);
    const rpc = (client, method) => body => promisify(client[method].bind(client))(body, deadline());
    return {
      port: actualPort, stop, child, bs,
      update: rpc(cas, 'batchUpdateBlobs'), read: rpc(cas, 'batchReadBlobs'),
      find: rpc(cas, 'findMissingBlobs'), query: rpc(bs, 'queryWriteStatus')
    };
  } finally {
    lines.close();
    child.stdout.resume();
  }
}

async function batch(server, method, items, expected = items.map(() => OK)) {
  const request = method === 'read' ? { digests: digests(items) } : { requests: items };
  const { responses } = await server[method]({ digestFunction: 1, ...request });
  assert.deepEqual(digests(responses), digests(items));
  assert.deepEqual(responses.map(item => item.status?.code ?? OK), expected);
  if (method === 'read') {
    responses.forEach((item, i) => {
      assert.equal(item.compressor, 0);
      assert.deepEqual(item.data, expected[i] === OK ? items[i].data : Buffer.alloc(0));
    });
  }
}

async function expectMissing(server, items, missing) {
  const reply = await server.find({ digestFunction: 1, blobDigests: digests(items) });
  assert.deepEqual(reply.missingBlobDigests, digests(missing));
}

async function upload(server, item) {
  const reply = await new Promise((resolve, reject) => {
    const stream = server.bs.write(deadline(), (error, result) => error ? reject(error) : resolve(result));
    stream.end({ resourceName: uploadName(item), data: item.data, finishWrite: true });
  });
  assert.equal(reply.committedSize, item.digest.sizeBytes);
}

async function waitUntil(check, description, signal) {
  const end = performance.now() + 18000;
  do {
    signal.throwIfAborted();
    try {
      if (await check()) return;
    } catch (error) {
      if (![UNAVAILABLE, DEADLINE_EXCEEDED].includes(error.code)) throw error;
    }
    await delay(100, undefined, { signal });
  } while (performance.now() < end);
  assert.fail('Timed out waiting for ' + description);
}

function debtFor(items) {
  const logicalBytes = items.reduce((sum, item) => sum + item.data.length, 0);
  return { version: 1, generation: '1', capacity: 65536, entries: items.length,
    logical_bytes: logicalBytes, groups: [{ group: 0, entries: 0, logical_bytes: 0 },
      { group: 1, entries: items.length, logical_bytes: logicalBytes }] };
}

async function expectDebt(actions, items, signal, draining = []) {
  const wanted = debtFor(items);
  const deadline = performance.now() + 6000;
  for (;;) {
    signal.throwIfAborted();
    try {
      const { stdout, stderr } = await promisify(execFile)(binary, ['repair-status', actions], {
        env, signal, timeout: 2500, killSignal: 'SIGKILL', maxBuffer: 8192
      });
      assert.equal(stderr, '');
      const actual = JSON.parse(stdout);
      if (!draining.length || actual.entries === wanted.entries) {
        assert.deepEqual(actual, wanted);
        return;
      }
      assert.deepEqual(actual, debtFor(draining));
    } catch (error) {
      if (error.code !== 1 || error.stdout ||
          !/repair status busy|action store busy or unavailable|cannot contact the live action authority/.test(error.stderr)) {
        throw error;
      }
    }
    assert.ok(performance.now() < deadline, 'repair status did not reach its expected state');
    await delay(125, undefined, { signal });
  }
}

async function exercise(fault) {
  const root = mkdtempSync(join(tmpdir(), 'forge-cluster-pressure-'));
  const fixture = new Set();
  const controller = new AbortController();
  const { signal } = controller;
  const stopAll = () => { for (const stop of fixture) void stop().catch(() => {}); };
  const interrupt = () => { process.exitCode = 1; controller.abort(); stopAll(); };
  const caseTimer = setTimeout(() => {
    controller.abort(new Error(fault + ' case exceeded its time budget'));
    stopAll();
  }, 65000);
  process.on('exit', stopAll);
  process.once('SIGINT', interrupt);
  process.once('SIGTERM', interrupt);
  try {
    const dirs = Array.from({ length: 6 }, (_, i) => join(root, 'owner' + i));
    const owners = [];
    for (const [i, dir] of dirs.entries()) {
      owners.push(await start(dir, fixture, signal, '0', [], i === 5 ? fault : undefined));
    }
    const [other, affected] = [owners.slice(0, 3), owners.slice(3)];
    const healthyWrites = healthy.slice(0, fault === 'quota' ? healthy.length : 3);
    const refused = fault === 'quota' ? [...denied, ...mixedDenied] : denied;
    const failed = affected[2]; // Both preceding replicas commit before the injected failure.
    const actions = join(root, 'actions');
    const layout = [other, affected].map(group => group.map(peer => peer.port).join(','));
    const startRouter = (port = '0') => start(actions, fixture, signal, port, layout);
    let router = await startRouter();
    const payload = join(dirs[5], 'payload.v1.seg');

    await batch(router, 'update', [prefix, healthy[0]]);
    for (const peer of owners) {
      const group = other.includes(peer) ? 0 : 1;
      const seed = [prefix, healthy[0]];
      await batch(peer, 'read', seed, seed.map(item => shard(item) === group ? OK : NOT_FOUND));
    }
    assert.deepEqual(readFileSync(payload), prefix.data);

    const error = fault === 'quota' ? RESOURCE_EXHAUSTED : INTERNAL;
    if (fault === 'quota') {
      await batch(router, 'update', [denied[0], healthy[1]], [error, OK]);
    } else {
      await Promise.all([
        assert.rejects(batch(router, 'update', [denied[0]]), { code: error }),
        batch(router, 'update', [healthy[1]])
      ]);
    }
    await Promise.all([
      assert.rejects(upload(router, denied[1]), { code: error }),
      upload(router, healthy[2])
    ]);
    // A second write to the still-connected pressured owner must also fail.
    if (fault === 'quota') await batch(router, 'update', [denied[0]], [error]);
    else await assert.rejects(batch(router, 'update', [denied[0]]), { code: error });
    for (const peer of affected.slice(0, 2)) await batch(peer, 'read', [prefix, ...denied]);
    assert.equal(failed.child.exitCode, null);
    assert.equal(failed.child.signalCode, null);
    await batch(failed, 'read', [prefix, ...denied], [OK, NOT_FOUND, NOT_FOUND]);
    await expectMissing(router, [prefix, ...denied], denied);
    const stored = fault === 'fsize' ? partial : prefix.data;
    assert.equal(statSync(payload).size, stored.length);
    assert.deepEqual(readFileSync(payload), stored);

    if (fault === 'quota') {
      const middlePort = affected[1].port;
      assert.equal((await affected[1].stop()).signal, 'SIGKILL');
      // The first owner can commit, the middle owner is disconnected, and
      // the last owner is still serving but rejects new payload bytes.
      await batch(router, 'update', [mixedDenied[0], healthy[3]], [RESOURCE_EXHAUSTED, OK]);
      await Promise.all([
        assert.rejects(upload(router, mixedDenied[1]), { code: RESOURCE_EXHAUSTED }),
        upload(router, healthy[4])
      ]);
      await batch(affected[0], 'read', [prefix, ...mixedDenied]);
      await batch(failed, 'read', [prefix, ...mixedDenied], [OK, NOT_FOUND, NOT_FOUND]);
      assert.deepEqual(readFileSync(payload), prefix.data);
      await expectMissing(router, [prefix, ...mixedDenied], mixedDenied);
      await expectDebt(actions, [], signal);
      affected[1] = await start(dirs[4], fixture, signal, middlePort, []);
      await batch(affected[1], 'read', [prefix, ...denied, ...mixedDenied],
        [OK, OK, OK, NOT_FOUND, NOT_FOUND]);
      assert.equal((await router.stop()).signal, 'SIGKILL');
      router = await startRouter(router.port);
      await expectMissing(router, [prefix, ...refused], refused);
    } else {
      await expectDebt(actions, [], signal);
    }
    for (const peer of other) await batch(peer, 'read', healthyWrites);
    await batch(router, 'read', [prefix, ...healthyWrites]);

    await failed.stop();
    const query = item => router.query({ resourceName: uploadName(item) });
    for (const item of refused) await assert.rejects(query(item), { code: NOT_FOUND });
    // The same router can acknowledge a real transport outage and enroll
    // repair for a fresh digest. The rejected inputs have no such enrollment.
    await upload(router, offline);
    assert.deepEqual(await query(offline), { committedSize: offline.digest.sizeBytes, complete: true });
    await expectDebt(actions, [offline], signal);

    if (fault === 'fsize') {
      const { stdout } = await promisify(execFile)(binary, ['maintenance', 'trim', dirs[5]], {
        env, signal, cwd: dirs[5], timeout: 8000, killSignal: 'SIGKILL', maxBuffer: 4096
      });
      assert.equal(stdout.trim(), 'reclaimed_bytes=' + chunk / 2);
      assert.deepEqual(readFileSync(payload), prefix.data);
    }

    const recovered = await start(dirs[5], fixture, signal, failed.port, []);
    await batch(recovered, 'read', [prefix, ...refused], [OK, ...refused.map(() => NOT_FOUND)]);
    // The other two contain both blobs. Missing replies demonstrate that the
    // router can reach the reopened member before the explicit client retry.
    await waitUntil(async () => {
      const { missingBlobDigests } = await router.find({ digestFunction: 1, blobDigests: digests(denied) });
      if (!missingBlobDigests.length) return false;
      assert.deepEqual(missingBlobDigests, digests(denied));
      return true;
    }, 'router contact with the reopened owner', signal);
    if (fault === 'quota') await batch(affected[1], 'read', mixedDenied, [NOT_FOUND, NOT_FOUND]);
    await batch(router, 'update', [denied[0]]);
    await upload(router, denied[1]);
    if (fault === 'quota') {
      await batch(router, 'update', [mixedDenied[0]]);
      await upload(router, mixedDenied[1]);
    }
    for (const peer of [...affected.slice(0, 2), recovered]) await batch(peer, 'read', [prefix, ...refused]);
    await batch(router, 'read', [prefix, ...refused, ...healthyWrites]);
    for (const item of refused) {
      assert.deepEqual(await query(item), { committedSize: item.digest.sizeBytes, complete: true });
    }
    await waitUntil(async () => {
      const { missingBlobDigests } = await recovered.find({ blobDigests: digests([offline]) });
      return missingBlobDigests.length === 0;
    }, 'repair of the acknowledged transport control', signal);
    for (const peer of [...affected.slice(0, 2), recovered]) await batch(peer, 'read', [offline]);
    await expectDebt(actions, [], signal, [offline]);

    console.log(JSON.stringify({ fault, refused: error, deniedObjects: denied.length,
      mixedDeniedObjects: refused.length - denied.length, unaffectedObjects: healthyWrites.length,
      verifiedCopiesAfterRetry: 3, repairDebtDrained: true,
      reclaimedTailBytes: stored.length - prefix.data.length, acknowledgedTransportControl: true }));
  } finally {
    clearTimeout(caseTimer);
    const results = await Promise.allSettled([...fixture].map(stop => stop()));
    process.removeListener('exit', stopAll);
    process.removeListener('SIGINT', interrupt);
    process.removeListener('SIGTERM', interrupt);
    for (const result of results) {
      if (result.status === 'rejected') throw result.reason;
    }
    rmSync(root, { recursive: true, force: true });
  }
}

const cases = options.length === 0 ? ['quota', 'fsize'] : ['quota'];
for (const fault of cases) await exercise(fault);
console.log(JSON.stringify({ fixture: 'cluster-pressure', completedCases: cases }));
