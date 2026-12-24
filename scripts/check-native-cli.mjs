// Exercise maintenance and cluster CLI contracts against disposable local stores.
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { fileURLToPath } from 'node:url';
import { blob } from './lib/native-store.mjs';
import { once } from 'node:events';
import { cpSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, unlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { promisify } from 'node:util';

assert.equal(process.platform, 'linux', 'Run the native CLI contract on Linux');
assert.equal(process.argv.length, 3, 'Usage: node scripts/check-native-cli.mjs path/to/forge-service');
const binary = resolve(process.argv[2]);
const root = mkdtempSync(join(tmpdir(), 'forge-cli-contract-'));
const run = promisify(execFile);
const live = new Set();
const timeout = { timeout: 15000, killSignal: 'SIGKILL', maxBuffer: 1 << 20 };
const digest = data => ({ hash: createHash('sha256').update(data).digest('hex'), sizeBytes: data.length });
const defs = loader.loadSync('build/bazel/remote/execution/v2/remote_execution.proto', {
  includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true
});
const { ContentAddressableStorage } = grpc.loadPackageDefinition(defs).build.bazel.remote.execution.v2;

async function cli(args, expected = 0) {
  try {
    const result = await run(binary, args, timeout);
    assert.equal(expected, 0, `command unexpectedly succeeded: ${args.join(' ')}`);
    assert.equal(result.stderr, '', result.stderr);
    return result.stdout;
  } catch (error) {
    assert.equal(error.code, expected, `unexpected exit for ${args.join(' ')}: ${error.stderr || error.message}`);
    assert.equal(error.signal, null);
    return (error.stdout ?? '') + (error.stderr ?? '');
  }
}

async function start(dir, port = 0, shards = []) {
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  const child = spawn(binary, shards.length ? ['cluster', dir, String(port), ...shards] : [dir, String(port)], {
    env: shards.length ? { PATH: process.env.PATH } : { PATH: process.env.PATH, FORGE_PREFILL_SOURCE: "1" }, stdio: ['ignore', 'pipe', 'inherit'],
  });
  const exited = once(child, 'exit');
  const lines = createInterface({ input: child.stdout });
  let address;
  try {
    [address] = await Promise.race([
      once(lines, 'line', { signal: AbortSignal.timeout(10000) }),
      exited.then(() => { throw Error('service exited before binding'); }),
    ]);
  } finally { lines.close(); child.stdout.resume(); }
  assert.match(address, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
  const stop = async () => {
    if (child.exitCode === null && child.signalCode === null) {
      child.kill('SIGTERM');
      const force = setTimeout(() => child.kill('SIGKILL'), 2000);
      try { await exited; } finally { clearTimeout(force); }
    }
    live.delete(stop);
  };
  live.add(stop);
  const client = new ContentAddressableStorage(address, grpc.credentials.createInsecure());
  return { dir, port: Number(address.split(':')[1]), client, stop: async () => { client.close(); await stop(); } };
}

async function write(owner, data) {
  const item = blob(data);
  const { responses } = await promisify(owner.client.batchUpdateBlobs.bind(owner.client))(
    { digestFunction: 1, requests: [item] }, { deadline: Date.now() + 5000 });
  assert.equal(responses.length, 1);
  assert.deepEqual(responses[0].digest, item.digest);
  assert.equal(responses[0].status?.code ?? 0, 0);
}
async function read(owner, data) {
  const item = blob(data);
  const { responses } = await promisify(owner.client.batchReadBlobs.bind(owner.client))(
    { digestFunction: 1, digests: [item.digest] }, { deadline: Date.now() + 5000 });
  assert.equal(responses.length, 1);
  assert.deepEqual(responses[0].digest, item.digest);
  return responses;
}
const bytes = value => readFileSync(value);
function snapshot(dir) {
  return readdirSync(dir).sort().map(name => {
    const file = join(dir, name);
    return [name, digest(bytes(file))];
  });
}
function sameSnapshot(before, dir) {
  assert.deepEqual(snapshot(dir), before, `failed command changed ${dir}`);
}

try {
  // Parse failures happen before a store is opened or a path is created.
  assert.match(await cli([], 1), /usage: forge-service/);
  const invalidHashDir = join(root, 'must-not-exist');
  assert.match(await cli(['maintenance', 'preview', invalidHashDir, 'bad'], 1), /invalid SHA-256 digest/);
  assert.equal(readdirSync(root).length, 0);

  const storeDir = join(root, 'owner');
  const owner = await start(storeDir);
  const objects = ['cli-contract-one', 'cli-contract-two', 'cli-contract-three'].map(x => Buffer.from(x));
  for (const data of objects) await write(owner, data);
  await owner.stop();


  const preview = await cli(['maintenance', 'preview', storeDir, digest(objects[0]).hash]);
  assert.match(preview, /^found=1 parts=\d+ exclusive_chunks=\d+ exclusive_bytes=\d+ invalidations=0 action_bytes=0 reclaimable_bytes=\d+\n$/);
  const badHashSnapshot = snapshot(storeDir);
  assert.match(await cli(['maintenance', 'evict', storeDir, 'g'.repeat(64)], 1), /invalid SHA-256 digest/);
  sameSnapshot(badHashSnapshot, storeDir);
  assert.match(await cli(['maintenance', 'compact', storeDir, 'extra'], 1), /usage: forge-service/);
  sameSnapshot(badHashSnapshot, storeDir);

  assert.equal(await cli(['maintenance', 'evict', storeDir, digest(objects[0]).hash]),
    'evicted=1 invalidations=0 reclaimed_bytes=0\n');
  assert.equal(await cli(['maintenance', 'evict', storeDir, digest(objects[0]).hash]),
    'evicted=0 invalidations=0 reclaimed_bytes=0\n');
  const compacted = await cli(['maintenance', 'compact', storeDir]);
  assert.match(compacted, /^moved_bytes=\d+ reclaimed_bytes=\d+\n$/);

  const tail = Buffer.from('unpublished-cli-tail');
  const segment = join(storeDir, 'payload.v1.seg');
  writeFileSync(segment, Buffer.concat([bytes(segment), tail]));
  assert.equal(await cli(['maintenance', 'trim', storeDir]), `reclaimed_bytes=${tail.length}\n`);
  assert.equal(await cli(['maintenance', 'trim', storeDir]), 'reclaimed_bytes=0\n');
  const reopened = await start(storeDir);
  const remaining = objects.slice(1);
  for (const data of remaining) {
    const result = await read(reopened, data);
    assert.deepEqual(result[0].data, data);
  }
  assert.equal((await read(reopened, objects[0]))[0].status.code, 5);
  await reopened.stop();

  // Exercise generation, row budgets, continuation tokens and stale generations
  // with a tiny one-group cluster. Each synthetic blob is copied to all peers.
  const sources = await Promise.all(Array.from({ length: 3 }, (_, i) => start(join(root, `member-${i}`))));
  const actions = join(root, 'actions');
  const router = await start(actions, 0, [sources.map(x => x.port).join(',')]);
  await router.stop();
  const legacy = join(root, 'legacy-actions');
  const missing = join(root, 'missing-membership');
  cpSync(actions, missing, { recursive: true });
  unlinkSync(join(missing, 'members.v1'));
  assert.match(await cli(['enroll', missing], 1), /missing previously accepted membership/);
  // Create a genuine receipt-less index with the original placement layout.
  const empty = await start(legacy);
  await empty.stop();
  cpSync(join(actions, 'placement.v1'), join(legacy, 'placement.v1'));
  assert.match(await cli(['enroll', legacy]), /enrolled|generation|^$/i);
  assert.match(await cli(['inspect-cluster', legacy]), /^generation=1\n/);
  const rows = [Buffer.from('reconcile-row-a'), Buffer.from('reconcile-row-b')];
  for (const source of sources) for (const data of rows) await write(source, data);
  const inspect = await cli(['inspect-cluster', actions]);
  assert.match(inspect, /^generation=1\ngroup=0 ports=\d+,\d+,\d+ weight=1 buckets=65536\n$/);
  const plan = await cli(['plan-growth', actions, '2']);
  assert.match(plan, /^generation=1 weights=\[1, 2\] moved_buckets=\d+ total_buckets=65536 from_groups=\[\d+\]\n$/);
  const beforeBadPlan = bytes(join(actions, 'members.v1'));
  for (const weight of ['0', '257']) {
    assert.match(await cli(['plan-growth', actions, weight], 1), /invalid weight|weight/i);
    assert.deepEqual(bytes(join(actions, 'members.v1')), beforeBadPlan);
  }
  const page = await cli(['reconcile', actions, '1', '0', '1', 'start']);
  const cursor = /next_cursor=([^\n]+)/.exec(page)?.[1];
  assert.ok(cursor && cursor !== 'done', page);
  for (const budget of ['0', '129']) {
    assert.match(await cli(['reconcile', actions, '1', '0', budget, 'start'], 1), /expected 1\.\.128 inventory rows/);
  }
  assert.match(await cli(['reconcile', actions, '1', '0', '1', 'not-a-cursor'], 1), /invalid reconciliation cursor/);
  await Promise.all(sources.map(x => x.stop()));

  const targets = Array.from({ length: 3 }, (_, i) => join(root, `target-${i}`));
  for (const dir of targets) mkdirSync(dir, { mode: 0o700 });
  const occupied = new Set(sources.map(owner => owner.port));
  const nextPorts = [41001, 41002, 41003, 41004, 41005, 41006].filter(port => !occupied.has(port)).slice(0, 3);
  const membersBeforeGrowth = bytes(join(actions, 'members.v1'));
  const oldStoresBeforeGrowth = sources.map(source => snapshot(source.dir));
  assert.match(await cli(['grow', actions, '0', nextPorts.join(','),
    ...sources.map(x => x.dir), ...targets], 1), /expected at most 8 groups with weights 1..=256/);
  assert.deepEqual(bytes(join(actions, 'members.v1')), membersBeforeGrowth);
  for (const [i, source] of sources.entries()) sameSnapshot(oldStoresBeforeGrowth[i], source.dir);
  const growth = await cli(['grow', actions, '2', nextPorts.join(','),
    ...sources.map(x => x.dir), ...targets]);
  assert.match(growth, /^generation=2 scanned_entries=6 moved_objects=1 logical_bytes=15 copies=3 caught_up=1\n$/);
  assert.match(await cli(['inspect-cluster', actions]), /^generation=2\n/);
  const membersAfterGrowth = bytes(join(actions, 'members.v1'));
  const oldStoresAfterGrowth = sources.map(source => snapshot(source.dir));
  for (const budget of ['0', '9']) {
    assert.match(await cli(['reclaim', 'preview', actions, '2', String(sources[0].port), budget, 'start',
      ...sources.map(x => x.dir), ...targets], 1), /reclaim victim budget/);
  }
  assert.match(await cli(['reconcile', actions, '1', '0', '1', cursor], 1), /reconciliation generation changed/);
  assert.deepEqual(bytes(join(actions, 'members.v1')), membersAfterGrowth);
  assert.match(await cli(['reclaim', 'preview', actions, '1', String(sources[0].port), '1', 'start',
    ...sources.map(x => x.dir), ...targets], 1), /reclaim|generation/i);
  for (const [i, source] of sources.entries()) sameSnapshot(oldStoresAfterGrowth[i], source.dir);

  console.log('Native maintenance and membership CLI contracts passed');
} finally {
  await Promise.allSettled([...live].map(stop => stop()));
  rmSync(root, { recursive: true, force: true });
}
