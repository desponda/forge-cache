import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { createConnection, createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { isDeepStrictEqual, promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { blob } from './lib/native-store.mjs';

assert.equal(process.argv.length, 3, 'Expected path to forge-service');
const binary = resolve(process.argv[2]);
const root = mkdtempSync(join(tmpdir(), 'forge-repair-status-'));
const actions = join(root, 'actions');
const env = { PATH: process.env.PATH };
const children = new Set();
const definitions = loader.loadSync('build/bazel/remote/execution/v2/remote_execution.proto', {
  includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String
});
const { ActionCache, ContentAddressableStorage } = grpc.loadPackageDefinition(definitions).build.bazel.remote.execution.v2;
const exec = promisify(execFile);
const deadline = () => ({ deadline: Date.now() + 7000 });

async function start(args, extraEnv = {}) {
  const child = spawn(binary, args, { env: { ...env, ...extraEnv }, stdio: ['ignore', 'pipe', 'inherit'] });
  const exited = once(child, 'exit');
  const clients = [];
  const stop = async () => {
    for (const client of clients) client.close();
    if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
    const [, signal] = await exited;
    children.delete(stop);
    return signal;
  };
  children.add(stop);
  const lines = createInterface({ input: child.stdout });
  try {
    const [address] = await Promise.race([
      once(lines, 'line', { signal: AbortSignal.timeout(10000) }),
      exited.then(result => { throw Error(`forge-service exited before binding (${result})`); })
    ]);
    assert.match(address, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
    const connect = Service => {
      const client = new Service(address, grpc.credentials.createInsecure(), { 'grpc.enable_retries': 0 });
      clients.push(client);
      return client;
    };
    const cas = connect(ContentAddressableStorage);
    const actions = connect(ActionCache);
    const rpc = (method, body) => {
      const client = method.endsWith('ActionResult') ? actions : cas;
      return promisify(client[method].bind(client))({ ...body, digestFunction: 1 }, deadline());
    };
    return { port: address.split(':')[1], stop, rpc };
  } finally {
    lines.close();
    child.stdout.resume();
  }
}

const status = (timeout = 5000) => exec(binary, ['repair-status', actions], {
  env, timeout, killSignal: 'SIGKILL', maxBuffer: 8192
});

function statusAddress() {
  const { dev, ino } = statSync(actions, { bigint: true });
  return `\0forge-repair-status-v1-${process.geteuid()}-${dev}-${ino}`;
}

async function pausedClient() {
  const socket = createConnection({ path: statusAddress() });
  socket.on('error', () => {});
  socket.pause();
  await once(socket, 'connect', { signal: AbortSignal.timeout(5000) });
  return socket;
}

async function occupyAddress() {
  const sockets = new Set();
  const server = createServer(socket => {
    sockets.add(socket);
    socket.on('error', () => {});
    socket.once('close', () => sockets.delete(socket));
  });
  server.listen(statusAddress());
  await once(server, 'listening', { signal: AbortSignal.timeout(5000) });
  const stop = async () => {
    for (const socket of sockets) socket.destroy();
    await new Promise(resolve => server.close(resolve));
    children.delete(stop);
  };
  children.add(stop);
  return { server, stop };
}

function expected(left, right) {
  const groups = [left, right].map((blobs, group) => ({
    group, entries: blobs.length, logical_bytes: blobs.reduce((sum, b) => sum + b.data.length, 0)
  }));
  return {
    version: 1, generation: '1', capacity: 65536, groups, entries: left.length + right.length,
    logical_bytes: groups[0].logical_bytes + groups[1].logical_bytes
  };
}

async function observe(report, allowProgress = false, allowRebind = false) {
  const until = Date.now() + 15000;
  for (;;) {
    try {
      const { stdout, stderr } = await status();
      assert.equal(stderr, '');
      const current = JSON.parse(stdout);
      if (!allowProgress || Date.now() >= until || isDeepStrictEqual(current, report)) {
        assert.deepEqual(current, report);
        return;
      }
      assert.equal(current.entries, current.groups.reduce((sum, group) => sum + group.entries, 0));
      assert.equal(current.logical_bytes, current.groups.reduce((sum, group) => sum + group.logical_bytes, 0));
    } catch (error) {
      const retry = /repair status busy|action store busy/.test(error.stderr)
        || (allowRebind && /cannot contact the live action authority/.test(error.stderr));
      if (Date.now() >= until || error.code !== 1 || error.stdout !== '' || !retry) throw error;
    }
    await sleep(250);
  }
}

async function writeActions(cluster, phase, count) {
  for (let i = 0; i < count; ++i) {
    const actionDigest = blob(Buffer.from(`repair-status ${phase} ${i}`)).digest;
    const exitCode = i + 1;
    const result = await cluster.rpc('updateActionResult', { actionDigest, actionResult: { exitCode } });
    assert.equal(result.exitCode, exitCode);
    const saved = await cluster.rpc('getActionResult', { actionDigest });
    assert.equal(saved.exitCode, exitCode);
  }
}

async function verify(endpoint, items) {
  const { responses } = await endpoint.rpc('batchReadBlobs', { digests: items.map(item => item.digest) });
  assert.equal(responses.length, items.length);
  for (const [i, response] of responses.entries()) {
    assert.deepEqual(response.digest, items[i].digest);
    assert.equal(response.status?.code ?? grpc.status.OK, grpc.status.OK);
    assert.ok(response.data.equals(items[i].data));
  }
}

const dirs = Array.from({ length: 6 }, (_, i) => join(root, `owner${i}`));
const [alpha, beta, delta] = ['alpha', 'beta', 'delta'].map(text => blob(Buffer.from(text)));
assert.deepEqual([alpha, beta, delta].map(item => parseInt(item.digest.hash.slice(0, 2), 16) % 2), [0, 0, 1]);
const owners = [];
const ports = [];
const router = () => start(['cluster', actions, '0', ports.slice(0, 3).join(','), ports.slice(3).join(',')],
  { FORGE_MIRROR_ACKS: '2' });

try {
  for (const dir of [...dirs, actions]) mkdirSync(dir, { mode: 0o700 });
  for (const [i, dir] of dirs.entries()) {
    owners[i] = await start([dir, '0']);
    ports[i] = owners[i].port;
  }
  let cluster = await router();
  await observe(expected([], []));
  await owners[0].stop();
  await owners[3].stop();
  for (const item of [alpha, alpha, beta, delta]) {
    const { responses } = await cluster.rpc('batchUpdateBlobs', { requests: [item] });
    assert.equal(responses.length, 1);
    assert.deepEqual(responses[0].digest, item.digest);
    assert.equal(responses[0].status?.code ?? grpc.status.OK, grpc.status.OK);
  }
  await observe(expected([alpha, beta], [delta]));
  await verify(cluster, [alpha, beta, delta]);
  const oldClient = await pausedClient();
  try {
    assert.equal(await cluster.stop(), 'SIGKILL');
    await assert.rejects(status, { code: 1, stdout: '', stderr: /cannot contact the live action authority/ });
    // A pathname of the same name must be irrelevant to the abstract address.
    const marker = join(actions, statusAddress().slice(1));
    writeFileSync(marker, 'unrelated file', { flag: 'wx' });
    cluster = await router();
    await observe(expected([alpha, beta], [delta]));
    assert.equal(readFileSync(marker, 'utf8'), 'unrelated file');
  } finally {
    oldClient.destroy();
  }

  await cluster.stop();
  await assert.rejects(status, { code: 1, stdout: '', stderr: /cannot contact the live action authority/ });
  const collision = await occupyAddress();
  const connected = once(collision.server, 'connection', { signal: AbortSignal.timeout(5000) });
  const blocked = status(15000);
  const aborted = assert.rejects(blocked, { code: 1, stdout: '' });
  aborted.catch(() => {});
  try {
    await connected;
    assert.ok(blocked.child.kill('SIGSTOP'));
    cluster = await router();
    await writeActions(cluster, 'occupied address', 2);
  } finally {
    await collision.stop();
    blocked.child.kill('SIGCONT');
    await aborted;
  }
  await observe(expected([alpha, beta], [delta]), false, true);

  const slow = await pausedClient();
  try {
    const replies = Promise.allSettled(Array.from({ length: 8 }, () => status()));
    await writeActions(cluster, 'concurrent diagnostics', 8);
    for (const reply of await replies) {
      if (reply.status === 'fulfilled') {
        assert.deepEqual(JSON.parse(reply.value.stdout), expected([alpha, beta], [delta]));
      } else {
        assert.equal(reply.reason.code, 1);
        assert.equal(reply.reason.stdout, '');
        assert.match(reply.reason.stderr, /repair status busy|action store busy/);
      }
    }
  } finally {
    slow.destroy();
  }
  await observe(expected([alpha, beta], [delta]));

  owners[0] = await start([dirs[0], ports[0]]);
  await observe(expected([], [delta]), true);
  await verify(owners[0], [alpha, beta]);
  owners[3] = await start([dirs[3], ports[3]]);
  await observe(expected([], []), true);
  await verify(owners[3], [delta]);
  await cluster.stop();

  const membership = join(actions, 'members.v1');
  const bytes = readFileSync(membership);
  bytes[bytes.length - 1] ^= 1;
  writeFileSync(membership, bytes);
  await assert.rejects(status, { code: 1, stdout: '', stderr: /invalid membership checksum/ });
  assert.deepEqual(readFileSync(membership), bytes);
  console.log('repair-status fixture passed');
} finally {
  await Promise.allSettled([...children].map(stop => stop()));
  rmSync(root, { recursive: true, force: true });
}
