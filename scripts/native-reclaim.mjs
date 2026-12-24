// Exercise offline reclamation through the CLI and read every copy through gRPC.
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { blob, digest } from './lib/native-store.mjs';

assert.equal(process.argv.length, 3, 'Expected path to forge-service');
const binary = resolve(process.argv[2]);
const root = mkdtempSync(join(tmpdir(), 'forge-reclaim-'));
const dirs = Array.from({ length: 9 }, (_, i) => join(root, 'owner-' + i));
const actionDir = join(root, 'actions');
const running = new Set();
const env = { PATH: process.env.PATH };
const options = { env, timeout: 30000, killSignal: 'SIGKILL', maxBuffer: 16384 };
const exec = promisify(execFile);
const command = async (args, limits) => (await exec(binary, args, {
  ...options, env: { ...env, ...limits }
})).stdout;

const defs = loader.loadSync('build/bazel/remote/execution/v2/remote_execution.proto', {
  includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true
});
const { ContentAddressableStorage, ActionCache } =
  grpc.loadPackageDefinition(defs).build.bazel.remote.execution.v2;

async function start(dir, port = '0', triples = [], ownerEnv = env) {
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  const args = triples.length ? ['cluster', dir, port, ...triples] : [dir, port];
  const child = spawn(binary, args, { env: ownerEnv, stdio: ['ignore', 'pipe', 'inherit'] });
  const closed = once(child, 'close');
  const clients = [];
  async function stop() {
    clients.forEach(client => client.close());
    child.kill('SIGKILL');
    await closed;
    running.delete(stop);
  }
  running.add(stop);
  const lines = createInterface({ input: child.stdout });
  const [address] = await Promise.race([
    once(lines, 'line', { signal: AbortSignal.timeout(10000) }),
    closed.then(() => { throw Error('server exited before listening'); })
  ]);
  lines.close();
  child.stdout.resume();
  assert.match(address, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
  const connect = Service => {
    const client = new Service(address, grpc.credentials.createInsecure(), { 'grpc.enable_retries': 0 });
    clients.push(client);
    return (method, body) => promisify(client[method].bind(client))(
      { digestFunction: 1, ...body }, { deadline: Date.now() + 10000 });
  };
  const cas = connect(ContentAddressableStorage);
  const ac = connect(ActionCache);
  return {
    port: address.split(':')[1], stop,
    update: body => ac('updateActionResult', body),
    get: body => ac('getActionResult', body),
    async put(items) {
      const { responses } = await cas('batchUpdateBlobs', { requests: items });
      assert.deepEqual(responses.map(r => r.digest), items.map(item => item.digest));
      assert.deepEqual(responses.map(r => r.status?.code ?? 0), items.map(() => 0));
    },
    async verify(items, expected) {
      const { responses } = await cas('batchReadBlobs', { digests: items.map(item => item.digest) });
      assert.deepEqual(responses.map(r => r.digest), items.map(item => item.digest));
      for (const [i, result] of responses.entries()) {
        const hit = expected.includes(items[i]);
        assert.equal(result.status?.code ?? 0, hit ? grpc.status.OK : grpc.status.NOT_FOUND);
        assert.deepEqual(result.data, hit ? items[i].data : Buffer.alloc(0));
      }
    }
  };
}

function summary(stdout) {
  return Object.fromEntries(stdout.trim().split('\n').at(-1).split(' ').map(part => part.split('=')));
}

async function killAfterFirstRemoval(args, firstDigest) {
  const checkpoint = join(root, 'reclaim-commit');
  const child = spawn(binary, args, {
    env: { ...env, FORGE_TEST_RECLAIM_PAUSE: checkpoint },
    stdio: ['pipe', 'ignore', 'inherit']
  });
  const closed = once(child, 'close');
  const controller = new AbortController();
  async function committed() {
    const deadline = performance.now() + 10000;
    while (performance.now() < deadline) {
      if (existsSync(checkpoint)) {
        const marker = readFileSync(checkpoint, 'utf8');
        if (marker.endsWith('\n')) return marker.trimEnd();
      }
      await delay(10, undefined, { signal: controller.signal });
    }
    throw Error('reclaim did not reach the debug commit checkpoint');
  }
  try {
    const marker = await Promise.race([
      committed(),
      closed.then(() => { throw Error('reclaim exited before the debug commit checkpoint'); })
    ]);
    assert.equal(marker, `reclaim_committed=${firstDigest}`);
    assert.ok(child.kill('SIGKILL'));
    assert.deepEqual(await closed, [null, 'SIGKILL']);
  } finally {
    controller.abort();
    if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
    await closed;
    child.stdin.destroy();
  }
}

async function run() {
  const owners = [];
  for (const dir of dirs.slice(0, 6)) owners.push(await start(dir));
  const scratch = [];
  for (let i = 0; i < 3; i++) scratch.push(await start(join(root, 'scratch-' + i)));
  const ports = [...owners, ...scratch].map(owner => owner.port);
  const triples = [0, 3, 6].map(i => ports.slice(i, i + 3).join(','));
  await Promise.all(scratch.map(owner => owner.stop()));

  // Independent 1:1 -> 1:1:2 vectors from the weighted growth fixture.
  const active = blob(Buffer.from('left'));
  const moved = ['beta', 'partial'].map(s => blob(Buffer.from(s)))
    .sort((a, b) => Buffer.compare(Buffer.from(a.digest.hash, 'hex'), Buffer.from(b.digest.hash, 'hex')));
  const items = [active, ...moved];
  const action = { actionDigest: digest(Buffer.from('link-after-reclaim')) };
  const outputs = items.map((item, i) => ({ path: i + '.o', digest: item.digest }));
  let router = await start(actionDir, '0', triples.slice(0, 2));
  await router.put(items);
  await router.update({ ...action, actionResult: { outputFiles: outputs } });
  await Promise.all([router, ...owners].map(server => server.stop()));

  dirs.slice(6).forEach(dir => mkdirSync(dir, { mode: 0o700 }));
  assert.match(await command(['grow', actionDir, '2', triples[2], ...dirs]), /generation=2 .*moved_objects=2 /);
  const reclaimArgs = (mode, { generation = '2', source = ports[0], count = '2', cursor = 'start',
    paths = dirs } = {}) => [
    'reclaim', mode, actionDir, generation, source, count, cursor, ...paths
  ];
  const reclaim = (mode, options) => command(reclaimArgs(mode, options), options?.limits);
  const reject = (options, pattern) => assert.rejects(reclaim('apply', options), { code: 1, stderr: pattern });

  const members = join(actionDir, 'members.v1');
  const placement = join(actionDir, 'placement.v1');
  const stable = [members, placement].map(path => readFileSync(path));
  const sourceSegment = join(dirs[0], 'payload.v1.seg');
  const sourceBytes = readFileSync(sourceSegment);
  await reject({ count: '999999999' }, /budget must be/);
  await reject({ generation: '1' }, /generation changed/);
  await reject({ paths: [dirs[1], dirs[0], ...dirs.slice(2)] }, /identity mismatch/);
  await reject({ limits: { FORGE_MAX_BYTES: '1' } }, /CAS capacity exceeded/);

  // Either the placement fence or any owner's lock blocks the entire apply.
  for (let i = 0; i < dirs.length; i++) owners[i] = await start(dirs[i], ports[i]);
  router = await start(actionDir, '0', triples);
  await reject({}, /lock|blocked|unavailable/i);
  await router.stop();
  await Promise.all(owners.slice(0, 8).map(owner => owner.stop()));
  await reject({}, new RegExp('owner ' + ports[8]));
  await owners[8].stop();

  const preview = await reclaim('preview', { count: '1' });
  const first = summary(preview);
  assert.equal(first.victims, '1');
  assert.match(preview, new RegExp('digest=' + moved[0].digest.hash));
  assert.match(first.next_cursor, /^[0-9a-f]{64}:[0-9a-f]{64}$/);
  await reject({ source: ports[1], cursor: first.next_cursor }, /different membership or source/);
  const remainder = summary(await reclaim('preview', { cursor: first.next_cursor }));
  assert.equal(remainder.victims, '1');
  assert.equal(remainder.next_cursor, 'done');

  // Break the first target verification, then restore it and lose the second
  // victim on the last target. The first commit survives a failed pass.
  const targetSegment = join(dirs[8], 'payload.v1.seg');
  const original = readFileSync(targetSegment);
  const damaged = Buffer.from(original);
  const offset = damaged.indexOf(moved[0].data);
  assert.ok(offset >= 0);
  damaged[offset] ^= 1;
  writeFileSync(targetSegment, damaged);
  await reject({}, new RegExp('current replica 9 for ' + moved[0].digest.hash + ' failed verification'));
  owners[0] = await start(dirs[0], ports[0]);
  await owners[0].verify(items, items);
  await owners[0].stop();
  writeFileSync(targetSegment, original);

  await command(['maintenance', 'evict', dirs[8], moved[1].digest.hash]);
  await reject({}, new RegExp('current replica 9 for ' + moved[1].digest.hash + ' has no copy'));
  owners[0] = await start(dirs[0], ports[0]);
  await owners[0].verify(items, [active, moved[1]]);
  await owners[0].stop();
  owners[8] = await start(dirs[8], ports[8]);
  await owners[8].put([moved[1]]);
  await owners[8].stop();

  const resumed = summary(await reclaim('apply'));
  assert.equal(resumed.victims, '1');
  assert.equal(resumed.logical_bytes, moved[1].digest.sizeBytes);
  assert.equal(resumed.next_cursor, 'done');
  assert.equal(summary(await reclaim('apply')).victims, '0');
  assert.deepEqual(readFileSync(sourceSegment), sourceBytes);

  const killedSource = { source: ports[2] };
  const killedSegment = join(dirs[2], 'payload.v1.seg');
  const killedBytes = readFileSync(killedSegment);
  await killAfterFirstRemoval(reclaimArgs('apply', killedSource), moved[0].digest.hash);
  owners[2] = await start(dirs[2], ports[2]);
  await owners[2].verify(items, [active, moved[1]]);
  await owners[2].stop();
  const retried = await reclaim('apply', killedSource);
  assert.match(retried, new RegExp('^digest=' + moved[1].digest.hash + ' '));
  assert.equal(summary(retried).victims, '1');
  assert.equal(summary(retried).next_cursor, 'done');
  assert.equal(summary(await reclaim('apply', killedSource)).victims, '0');
  assert.deepEqual(readFileSync(killedSegment), killedBytes);
  for (const [i, path] of [members, placement].entries()) assert.deepEqual(readFileSync(path), stable[i]);

  const expected = [[active], items, [active], [], [], [], moved, moved, moved];
  for (let i = 0; i < dirs.length; i++) {
    owners[i] = await start(dirs[i], ports[i], [], { ...env, FORGE_PREFILL_SOURCE: '1' });
    await owners[i].verify(items, expected[i]);
  }
  router = await start(actionDir, '0', triples);
  // One historical owner still lists the two moved keys. A live sweep
  // must leave those keys absent on both reclaimed members.
  const sweep = await command(['reconcile', actionDir, '2', '0', '128', 'start']);
  assert.match(sweep, /^scanned=3 verified=1 repaired=0 logical_bytes=\d+ next_cursor=done\s*$/);
  for (let i = 0; i < 3; i++) await owners[i].verify(items, expected[i]);
  await router.verify(items, items);
  const result = await router.get(action);
  assert.deepEqual(result.outputFiles.map(({ path, digest }) => ({ path, digest })), outputs);
  await router.stop();

  await owners[1].update({ ...action, actionResult: { outputFiles: outputs } });
  await Promise.all(owners.map(owner => owner.stop()));
  await reject({ source: ports[1] }, /source must be dedicated CAS/);
  owners[1] = await start(dirs[1], ports[1]);
  await owners[1].verify(items, items);
  assert.equal((await owners[1].get(action)).outputFiles.length, outputs.length);
  await owners[1].stop();
  console.log('verified offline reclaim, process kill after durable removal, unchanged segments and action results');
}

try {
  await run();
} finally {
  await Promise.all([...running].map(stop => stop()));
  rmSync(root, { recursive: true, force: true });
}
