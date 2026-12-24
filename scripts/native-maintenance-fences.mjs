// Exercise competing local processes and one offline placement cutover.
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync } from 'node:fs';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { blob, digest } from './lib/native-store.mjs';

assert.equal(process.platform, 'linux', 'Maintenance fence fixture requires Linux');
assert.equal(process.argv.length, 3, 'Usage: node scripts/native-maintenance-fences.mjs PATH_TO_BINARY');
process.env.no_grpc_proxy = '127.0.0.1';
const binary = resolve(process.argv[2]);
const definitions = loader.loadSync('build/bazel/remote/execution/v2/remote_execution.proto', {
  includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true
});
const { ActionCache, ContentAddressableStorage } =
  grpc.loadPackageDefinition(definitions).build.bazel.remote.execution.v2;
const { NOT_FOUND, OK } = grpc.status;

const root = mkdtempSync(join(tmpdir(), 'forge-maintenance-fences-'));
const dirs = Array.from({ length: 6 }, (_, i) => join(root, 'owner-' + i));
const actions = join(root, 'actions');
for (const dir of [...dirs, actions]) mkdirSync(dir, { mode: 0o700 });
const children = new Map();
const clients = new Set();
const reservations = [];
const env = {
  PATH: process.env.PATH, FORGE_MAX_BYTES: '65536', FORGE_MAX_OBJECTS: '32', FORGE_MAX_PARTS: '128'
};
const exec = promisify(execFile);
const lockError = /WouldBlock|Resource temporarily unavailable/;
const killChildren = () => { for (const child of children.keys()) child.kill('SIGKILL'); };
process.once('exit', killChildren);
for (const signal of ['SIGINT', 'SIGTERM']) process.once(signal, () => process.exit(1));

async function within(promise, label) {
  let timer;
  try {
    return await Promise.race([promise, new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error(label + ' timed out')), 10000);
    })]);
  } finally {
    clearTimeout(timer);
  }
}

function track(child) {
  const closed = once(child, 'close');
  children.set(child, closed);
  const forget = () => children.delete(child);
  closed.then(forget, forget);
  return closed;
}

function command(args, settings = {}) {
  const result = exec(binary, args, {
    cwd: root, env: { ...env, ...settings }, timeout: 15000, killSignal: 'SIGKILL', maxBuffer: 4096
  });
  track(result.child);
  return result;
}

function refused(error, pattern) {
  assert.equal(error.code, 1, error.stderr);
  assert.equal(error.signal, null);
  assert.equal(error.stdout, '');
  assert.match(error.stderr, pattern);
  return true;
}

async function start(args) {
  const label = args[0] === 'cluster' ? args[1] : args[0];
  const child = spawn(binary, args, { cwd: root, env, stdio: ['ignore', 'pipe', 'pipe'] });
  const closed = track(child);
  let stderr = '';
  child.stderr.on('data', part => { stderr = (stderr + part).slice(-4096); });
  const lines = createInterface({ input: child.stdout });
  let address;
  try {
    [address] = await within(Promise.race([
      once(lines, 'line'),
      closed.then(status => assert.fail(`${label} exited before listening (${status}): ${stderr}`))
    ]), label + ' startup');
  } finally {
    lines.close();
    child.stdout.resume();
  }
  assert.match(address, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
  const opened = [];
  function connect(Service) {
    const client = new Service(address, grpc.credentials.createInsecure(), { 'grpc.enable_retries': 0 });
    opened.push(client);
    clients.add(client);
    return (method, body) => promisify(client[method].bind(client))(
      { digestFunction: 1, ...body }, { deadline: Date.now() + 5000 });
  }
  return {
    port: address.split(':')[1],
    cas: connect(ContentAddressableStorage),
    ac: connect(ActionCache),
    async stop(signal) {
      for (const client of opened) {
        client.close();
        clients.delete(client);
      }
      assert.ok(child.kill(signal), label + ' did not accept ' + signal);
      assert.deepEqual(await within(closed, label + ' shutdown'),
        signal === 'SIGTERM' ? [0, null] : [null, 'SIGKILL'], stderr);
    }
  };
}

async function reservePorts() {
  for (let i = 0; i < 3; i++) {
    const listener = createServer(socket => socket.destroy());
    reservations.push(listener);
    const ready = once(listener, 'listening');
    listener.listen(0, '127.0.0.1');
    await within(ready, 'port reservation');
  }
  return reservations.map(listener => String(listener.address().port));
}

async function releasePorts() {
  await Promise.all(reservations.map(listener => within(
    new Promise(resolve => listener.close(resolve)), 'port release'
  )));
  reservations.length = 0;
}

async function put(server, items) {
  const { responses } = await server.cas('batchUpdateBlobs', { requests: items });
  assert.deepEqual(responses.map(response => response.digest), items.map(item => item.digest));
  assert.deepEqual(responses.map(response => response.status?.code ?? OK), items.map(() => OK));
}

async function verify(server, hits, misses = []) {
  const items = [...hits, ...misses];
  const { responses } = await server.cas('batchReadBlobs', { digests: items.map(item => item.digest) });
  assert.deepEqual(responses.map(response => response.digest), items.map(item => item.digest));
  for (const [i, response] of responses.entries()) {
    const hit = i < hits.length;
    assert.equal(response.status?.code ?? OK, hit ? OK : NOT_FOUND);
    assert.equal(response.compressor, 0);
    assert.deepEqual(response.data, hit ? items[i].data : Buffer.alloc(0));
  }
}

async function run() {
  const oldDirs = dirs.slice(0, 3);
  const newDirs = dirs.slice(3);
  const owners = [];
  for (const dir of oldDirs) owners.push(await start([dir, '0']));
  const ports = owners.map(owner => owner.port);
  const first = ports.join(',');
  let router = await start(['cluster', actions, '0', first]);
  const routerPort = router.port;
  // Independent rank vectors for the 1 -> 1:1 append. Bucket 49017 stays
  // on the original triple and bucket 59137 moves to the new triple.
  const [anchor, portable, victim] = ['anchor', 'portable', 'tail only'].map(value => blob(Buffer.from(value)));
  const items = [anchor, portable];
  const action = { actionDigest: digest(Buffer.from('maintenance replay')) };
  const outputs = items.map((item, i) => ({ path: `${i}.o`, digest: item.digest }));
  const segment = dir => join(dir, 'payload.v1.seg');
  const evict = ['maintenance', 'evict', dirs[0], victim.digest.hash];
  const verifyAction = async () => {
    const result = await router.ac('getActionResult', action);
    assert.deepEqual(result.outputFiles.map(({ path, digest }) => ({ path, digest })), outputs);
    await verify(router, items);
  };

  await put(router, items);
  await router.ac('updateActionResult', { ...action, actionResult: { outputFiles: outputs } });
  await verifyAction();
  const originalBytes = oldDirs.map(dir => readFileSync(segment(dir)));
  await put(owners[0], [victim]);
  const withVictim = Buffer.concat([originalBytes[0], victim.data]);
  assert.deepEqual(readFileSync(segment(dirs[0])), withVictim);
  await Promise.all([
    assert.rejects(command([dirs[0], '0'], { FORGE_RETENTION: 'fifo' }), error => refused(error, lockError)),
    assert.rejects(command(evict), error => refused(error, lockError)),
    verify(owners[0], [...items, victim])
  ]);
  assert.deepEqual(readFileSync(segment(dirs[0])), withVictim);
  const added = await reservePorts();
  assert.equal(new Set([...ports, routerPort, ...added]).size, 7);
  await owners[0].stop('SIGTERM');
  assert.equal((await command(evict)).stdout.trim(),
    `evicted=1 invalidations=0 reclaimed_bytes=${victim.data.length}`);
  assert.deepEqual(readFileSync(segment(dirs[0])), originalBytes[0]);

  const second = added.join(',');
  const grow = ['grow', actions, '1', second, ...dirs];
  const snapshot = () => [
    join(actions, 'placement.v1'), join(actions, 'members.v1'), ...oldDirs.map(segment)
  ].map(path => readFileSync(path));
  const unchanged = snapshot();
  const verifyRefusal = () => {
    assert.deepEqual(snapshot(), unchanged);
    assert.deepEqual(newDirs.map(dir => readdirSync(dir)), [[], [], []]);
  };

  // Keep only the router live so the action-store lock is the sole store fence.
  await Promise.all(owners.slice(1).map(owner => owner.stop('SIGTERM')));
  assert.match((await command(['plan-growth', actions, '1'])).stdout,
    /^generation=1 weights=\[1, 1\] moved_buckets=32768\b/);
  await assert.rejects(command(['cluster', actions, '0', first]), error => refused(error, lockError));
  await assert.rejects(command([actions, '0']), error => refused(error, /use cluster mode for an action directory/));
  await assert.rejects(command(grow), error => refused(error, lockError));
  verifyRefusal();
  await router.stop('SIGKILL');

  // Now only one source is live. Growth has to acquire that owner's lock too.
  owners[0] = await start([dirs[0], ports[0]]);
  await verify(owners[0], items, [victim]);
  await assert.rejects(command(grow), error => refused(error, lockError));
  verifyRefusal();
  await verify(owners[0], items, [victim]);
  await owners[0].stop('SIGKILL');

  // A late contender may see the new generation after the winner unlocks.
  const results = await Promise.allSettled([command(grow), command(grow)]);
  const success = results.filter(result => result.status === 'fulfilled');
  const failure = results.filter(result => result.status === 'rejected');
  assert.equal(success.length, 1, JSON.stringify(results));
  assert.equal(failure.length, 1);
  refused(failure[0].reason, /WouldBlock|Resource temporarily unavailable|expected all current directories/);
  assert.match(success[0].value.stdout, /^generation=2 scanned_entries=6 moved_objects=1 logical_bytes=8 copies=3 caught_up=1\s*$/);
  assert.equal((await command(['inspect-cluster', actions])).stdout.trim(), [
    'generation=2', `group=0 ports=${first} weight=1 buckets=32768`,
    `group=1 ports=${second} weight=1 buckets=32768`
  ].join('\n'));
  assert.deepEqual(readFileSync(join(actions, 'placement.v1')), unchanged[0]);
  assert.deepEqual(oldDirs.map(dir => readFileSync(segment(dir))), originalBytes);
  assert.deepEqual(newDirs.map(dir => readFileSync(segment(dir))), newDirs.map(() => portable.data));

  for (const [i, port] of ports.entries()) owners[i] = await start([dirs[i], port]);
  await releasePorts();
  for (const [i, port] of added.entries()) owners[i + 3] = await start([dirs[i + 3], port]);
  router = await start(['cluster', actions, routerPort, first, second]);
  await verifyAction();
  await Promise.all(owners.map((owner, i) => i < 3
    ? verify(owner, items, [victim]) : verify(owner, [portable], [anchor, victim])));
  await router.stop('SIGTERM');
  await Promise.all(owners.map(owner => owner.stop('SIGTERM')));
  console.log('Maintenance fences passed owner and action-directory contention, lock release and one intact growth');
}

try {
  await run();
} finally {
  for (const client of clients) client.close();
  killChildren();
  const stopped = await Promise.allSettled([
    ...[...children.values()].map(closed => within(closed, 'child cleanup')),
    releasePorts()
  ]);
  for (const result of stopped) {
    if (result.status === 'rejected') throw result.reason;
  }
  rmSync(root, { recursive: true, force: true });
}
