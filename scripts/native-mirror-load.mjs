// v1. One hot CAS digest through one loopback router and three mirrors.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { blob } from './lib/native-store.mjs';
import { distribution } from './lib/pressure-validation.mjs';

assert.equal(process.argv.length, 3, 'Expected path to forge-service');
const binary = resolve(process.argv[2]);
process.env.no_grpc_proxy = '127.0.0.1';
const defs = loader.loadSync('build/bazel/remote/execution/v2/remote_execution.proto', {
  includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true
});
const { ContentAddressableStorage } = grpc.loadPackageDefinition(defs).build.bazel.remote.execution.v2;
const hot = blob(Buffer.alloc(64 * 1024, 37));
const warmup = 24, attempts = 384;
const now = process.hrtime.bigint;
const root = mkdtempSync(join(tmpdir(), 'forge-mirror-load-'));
const servers = [];
const loopback = /^127\.0\.0\.1:[1-9]\d{0,4}$/;

function stopAll() {
  for (const server of servers) server.stop();
}
for (const event of ['exit', 'SIGTERM', 'SIGINT']) process.on(event, stopAll);

async function start(name, ports) {
  const dir = join(root, name);
  mkdirSync(dir, { mode: 0o700 });
  const env = { PATH: process.env.PATH };
  if (!ports) env.FORGE_INVENTORY_PORT = '0';
  const args = ports ? ['cluster', dir, '0', ports.join(',')] : [dir, '0'];
  const child = spawn(binary, args, { cwd: dir, env, stdio: ['ignore', 'pipe', 'inherit'] });
  const exited = once(child, 'exit');
  const alive = () => child.pid && child.exitCode === null && child.signalCode === null;
  const stop = () => { if (alive()) child.kill('SIGKILL'); };
  servers.push({ stop, exited, alive });
  const lines = createInterface({ input: child.stdout });
  const [line] = await Promise.race([
    once(lines, 'line', { signal: AbortSignal.timeout(10000) }),
    exited.then(() => { throw Error(name + ' exited before listening'); })
  ]);
  lines.close();
  child.stdout.resume();
  const [address, inventory] = line.split(' inventory=');
  assert.match(address, loopback);
  if (!ports) assert.match(inventory, loopback);
  return { address, inventory, stop, exited };
}

async function hits(owner) {
  if (!owner) return null;
  const response = await fetch('http://' + owner.inventory + '/metrics', {
    signal: AbortSignal.timeout(5000), redirect: 'error'
  });
  assert.equal(response.status, 200);
  const match = (await response.text()).match(/^forge_cache_batch_read_blobs_items_total\{outcome="hit"\} (\d+)$/m);
  assert.ok(match, 'missing owner hit counter');
  return Number(match[1]);
}

async function readOne(read) {
  let reply;
  try {
    reply = await read({ digestFunction: 1, digests: [hot.digest] }, { deadline: Date.now() + 5000 });
  } catch (error) {
    assert.ok(Number.isInteger(error.code) && error.code > 0);
    return 'rpc_' + error.code;
  }
  assert.equal(reply.responses.length, 1);
  const [item] = reply.responses;
  assert.deepEqual(item.digest, hot.digest);
  assert.equal(item.compressor, 0);
  const code = item.status?.code ?? grpc.status.OK;
  if (code !== grpc.status.OK) {
    assert.equal(item.data.length, 0);
    return 'item_' + code;
  }
  assert.ok(item.data.equals(hot.data), 'incorrect successful read');
  return null;
}

// No client retries. Failures consume attempts and elapsed time. Only verified
// successes contribute latency samples, including client decoding and checks.
async function run(read, owners, concurrency) {
  async function load(count) {
    const samples = [], failures = {};
    const start = now();
    await Promise.all(Array.from({ length: concurrency }, async () => {
      for (let i = 0; i < count / concurrency; i++) {
        const sent = now();
        assert.ok(sent - start < 30000000000n, 'load exceeded 30 seconds');
        const error = await readOne(read);
        if (error) failures[error] = (failures[error] ?? 0) + 1;
        else samples.push(Number(now() - sent));
      }
    }));
    return { samples, failures, elapsed_ns: Number(now() - start) };
  }
  const warm = await load(warmup);
  const before = await Promise.all(owners.map(hits));
  const { samples, failures, elapsed_ns } = await load(attempts);
  const after = await Promise.all(owners.map(hits));
  const owner_hits = after.map((n, i) => n === null ? null : n - before[i]);
  const succeeded = samples.length;
  assert.ok(owner_hits.every(n => n === null || Number.isSafeInteger(n) && n >= 0));
  if (succeeded === attempts && warm.samples.length === warmup) {
    assert.equal(owner_hits.reduce((sum, n) => sum + (n ?? 0), 0), attempts);
  }
  return {
    offline: !owners[0], concurrency, elapsed_ns, succeeded, errors: attempts - succeeded,
    errors_by_code: failures, warmup_errors: warm.failures, owner_hits,
    successes_per_second: succeeded * 1e9 / elapsed_ns,
    ...distribution(samples), insufficient: succeeded < 100
  };
}

let cas;
try {
  const owners = [];
  for (let i = 0; i < 3; i++) owners.push(await start('owner-' + i));
  const router = await start('actions', owners.map(o => o.address.split(':')[1]));
  cas = new ContentAddressableStorage(router.address, grpc.credentials.createInsecure(),
    { 'grpc.enable_retries': 0 });
  const write = promisify(cas.batchUpdateBlobs.bind(cas));
  const read = promisify(cas.batchReadBlobs.bind(cas));
  const { responses } = await write({ digestFunction: 1, requests: [hot] }, { deadline: Date.now() + 10000 });
  assert.deepEqual(responses.map(r => r.digest), [hot.digest]);
  assert.equal(responses[0].status?.code ?? grpc.status.OK, grpc.status.OK);
  const cases = [];
  for (const concurrency of [1, 4]) cases.push(await run(read, owners, concurrency));
  assert.ok(servers.every(s => s.alive()));
  owners[0].stop();
  await owners[0].exited;
  owners[0] = null;
  for (const concurrency of [1, 4]) cases.push(await run(read, owners, concurrency));
  assert.ok(servers.slice(1).every(s => s.alive()));
  console.log(JSON.stringify({ version: 1, blob_bytes: hot.data.length, warmup, attempts, cases }));
} finally {
  cas?.close();
  stopAll();
  await Promise.allSettled(servers.map(s => s.exited));
  rmSync(root, { recursive: true, force: true });
}
