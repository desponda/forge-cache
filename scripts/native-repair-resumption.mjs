// Recover a frozen acknowledgement ledger through a strict router restart.
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { blob, digest } from './lib/native-store.mjs';
import { OK, startCluster } from './lib/rolling-load.mjs';

assert.equal(process.platform, 'linux', 'Repair resumption fixture requires Linux');
assert.equal(process.argv.length, 3, 'Usage: node scripts/native-repair-resumption.mjs PATH_TO_BINARY');
process.env.no_grpc_proxy = '127.0.0.1';
const defs = loader.loadSync('build/bazel/remote/execution/v2/remote_execution.proto', {
  includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String
});
const { ContentAddressableStorage } = grpc.loadPackageDefinition(defs).build.bazel.remote.execution.v2;
const exec = promisify(execFile);
const binary = resolve(process.argv[2]);
const root = mkdtempSync(join(tmpdir(), 'forge-repair-resumption-'));
const actions = join(root, 'actions');
const stopAt = performance.now() + 75000;
const remaining = () => Math.max(1, stopAt - performance.now());
const controller = new AbortController();
const { signal } = controller;
const timer = setTimeout(() => controller.abort(new Error('Repair resumption exceeded 75 seconds')), remaining());
const interrupt = name => controller.abort(new Error('Interrupted by ' + name));
process.once('SIGINT', interrupt);
process.once('SIGTERM', interrupt);
const recovery = { signal, remaining };
const degraded = startCluster(binary, root, 2, recovery);
const strict = startCluster(binary, root, 3, recovery);

const healthy = blob(Buffer.from('replicated before the outage'));
// More than one repair page, with distinct sizes to check logical bytes as well as count.
const cohort = Array.from({ length: 18 }, (_, index) => blob(Buffer.alloc(1024 + 17 * index, index + 1)));
const items = [healthy, ...cohort];
assert.equal(new Set(items.map(item => item.digest.hash)).size, items.length);
const sizes = cohort.map(item => item.data.length);
const sum = integers => integers.reduce((total, current) => total + current, 0);
const action = { actionDigest: digest(Buffer.from('repair resumption result')) };
const result = { outputFiles: [cohort[0], cohort.at(-1)].map((item, i) => ({
  path: `${i}.o`, digest: item.digest
})) };

function expected(entries, logical_bytes) {
  return {
    version: 1, generation: '1', capacity: 65536, entries, logical_bytes,
    groups: [{ group: 0, entries, logical_bytes }]
  };
}

function status(until) {
  signal.throwIfAborted();
  return exec(binary, ['repair-status', actions], {
    cwd: root, env: { PATH: process.env.PATH }, signal, killSignal: 'SIGKILL', maxBuffer: 8192,
    timeout: Math.max(1, Math.min(4000, remaining(), until - performance.now()))
  });
}

function statusError(error, pattern) {
  return error.code === 1 && error.signal === null && error.stdout === '' && pattern.test(error.stderr);
}

async function observe(until, starting = false) {
  for (;;) {
    assert.ok(performance.now() < until, 'timed out waiting for repair-status');
    try {
      const { stdout, stderr } = await status(until);
      assert.equal(stderr, '');
      const report = JSON.parse(stdout);
      const { entries, logical_bytes } = report;
      assert.ok(Number.isInteger(entries) && entries >= 0 && entries <= cohort.length, stdout);
      assert.ok(Number.isInteger(logical_bytes) &&
        logical_bytes >= sum(sizes.slice(0, entries)) &&
        logical_bytes <= sum(sizes.slice(sizes.length - entries)), stdout);
      assert.deepEqual(report, expected(entries, logical_bytes));
      return report;
    } catch (error) {
      const busy = statusError(error, /repair status busy|action store busy or unavailable/);
      const binding = starting && statusError(error, /cannot contact the live action authority/);
      if (!busy && !binding) throw error;
      await sleep(250, undefined, { signal });
    }
  }
}

async function verify(server, ledger) {
  // The shared client also compares successful read data byte for byte.
  assert.deepEqual(await server.read(ledger), ledger.map(() => ({ code: OK, source: 'item' })));
}

async function strictPresence(port, expectUnavailable) {
  const client = new ContentAddressableStorage('127.0.0.1:' + port, grpc.credentials.createInsecure(), {
    'grpc.enable_http_proxy': 0, 'grpc.enable_retries': 0
  });
  const close = () => client.close();
  signal.addEventListener('abort', close, { once: true });
  try {
    signal.throwIfAborted();
    const call = promisify(client.findMissingBlobs.bind(client))(
      { digestFunction: 1, blobDigests: items.map(item => item.digest) },
      { deadline: Date.now() + Math.min(8000, remaining()) }
    );
    if (expectUnavailable) {
      await assert.rejects(call, { code: grpc.status.UNAVAILABLE });
    } else {
      assert.deepEqual((await call).missingBlobDigests ?? [], []);
    }
  } finally {
    signal.removeEventListener('abort', close);
    close();
  }
}

async function run() {
  const owners = [];
  for (let i = 0; i < 3; i++) owners.push(await degraded.start(`owner-${i}`));
  const ports = owners.map(owner => owner.port);
  let router = await degraded.start('actions', '0', ports);
  const routerPort = router.port;
  const files = ['placement.v1', 'members.v1'];
  const placement = files.map(file => readFileSync(join(actions, file)));
  const checkPlacement = () => assert.deepEqual(files.map(file => readFileSync(join(actions, file))), placement);
  const empty = expected(0, 0);
  const pending = expected(cohort.length, sum(sizes));
  const nextSample = () => performance.now() + 6000;
  assert.deepEqual(await observe(nextSample(), true), empty);
  assert.deepEqual(await router.write(healthy), { code: OK, source: 'item' });
  await Promise.all(owners.map(owner => verify(owner, [healthy])));

  await owners[0].crash();
  const offlineSegment = join(root, 'owner-0', 'payload.v1.seg');
  assert.deepEqual(readFileSync(offlineSegment), healthy.data);
  for (const item of cohort) assert.deepEqual(await router.write(item), { code: OK, source: 'item' });
  assert.deepEqual(await router.action('updateActionResult', { ...action, actionResult: result }, result),
    { code: OK, source: 'rpc' });
  await Promise.all(owners.slice(1).map(owner => verify(owner, items)));
  assert.deepEqual(await observe(nextSample()), pending);

  await router.crash();
  await assert.rejects(status(nextSample()),
    error => statusError(error, /cannot contact the live action authority/));
  // Reuse the same authority with the default three-ack policy. All subsequent
  // client requests are read-only, including the strict presence check.
  router = await strict.start('actions', routerPort, ports);
  assert.deepEqual(await observe(nextSample(), true), pending);
  checkPlacement();
  await strictPresence(routerPort, true);

  await owners[1].crash();
  await verify(router, items);
  assert.deepEqual(await router.action('getActionResult', action, result), { code: OK, source: 'rpc' });
  assert.deepEqual(await observe(nextSample()), pending);
  owners[1] = await strict.start('owner-1', ports[1]);
  await verify(owners[1], items);
  assert.deepEqual(readFileSync(offlineSegment), healthy.data);

  owners[0] = await strict.start('owner-0', ports[0]);
  const until = Math.min(stopAt, performance.now() + 20000);
  let previous = pending;
  for (;;) {
    const sample = await observe(until);
    assert.ok(sample.entries <= previous.entries && sample.logical_bytes <= previous.logical_bytes,
      { previous, sample });
    if (sample.entries === previous.entries) assert.equal(sample.logical_bytes, previous.logical_bytes);
    else assert.ok(sample.logical_bytes < previous.logical_bytes, { previous, sample });
    if (sample.entries === 0) {
      assert.deepEqual(sample, empty);
      break;
    }
    previous = sample;
    await sleep(250, undefined, { signal });
  }

  await Promise.all(owners.map(owner => verify(owner, items)));
  await strictPresence(routerPort, false);
  await verify(router, items);
  assert.deepEqual(await router.action('getActionResult', action, result), { code: OK, source: 'rpc' });
  checkPlacement();
  console.log(`Repair resumption preserved ${pending.entries} debts (${pending.logical_bytes} logical bytes), ` +
    'served one-owner reads, and verified all three copies after strict recovery');
}

try {
  await run();
} finally {
  clearTimeout(timer);
  process.removeListener('SIGINT', interrupt);
  process.removeListener('SIGTERM', interrupt);
  const stopped = await Promise.allSettled([strict.dispose(), degraded.dispose()]);
  for (const result of stopped) {
    if (result.status === 'rejected') throw result.reason;
  }
  rmSync(root, { recursive: true, force: true });
}
