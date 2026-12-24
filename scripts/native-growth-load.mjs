import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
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

assert.equal(process.argv.length, 3, 'Usage: node scripts/native-growth-load.mjs BINARY');
const binary = resolve(process.argv[2]);
const defs = loader.loadSync('build/bazel/remote/execution/v2/remote_execution.proto', {
  includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true
});
const { ContentAddressableStorage } = grpc.loadPackageDefinition(defs).build.bazel.remote.execution.v2;
const { OK, NOT_FOUND } = grpc.status;
const runCommand = promisify(execFile);
const env = { PATH: process.env.PATH };
const rate = 64;
const budget = 4096;
const weight = 2;
const seedCount = 1024;
const lateCount = 64;
const sizes = [4096, 16384, 65536];
const items = Array.from({ length: seedCount + lateCount }, (_, i) => blob(createHash('shake256', {
  outputLength: sizes[i % sizes.length]
}).update(`forge-growth-load-v1/${i}`).digest()));
assert.equal(new Set(items.map(item => item.digest.hash)).size, items.length);
const seed = items.slice(0, seedCount);
const late = items.slice(seedCount);
const bytes = entries => entries.reduce((sum, item) => sum + item.data.length, 0);

// Placement v1 at weights 1:1:2 keeps the lowest 16,384 ranks of each parity.
// Sort all ranks here independently of the service's partition selection.
function rank(id) {
  const u64 = value => BigInt.asUintN(64, value);
  let z = (3n << 32n) + BigInt(id) + 0x9e3779b97f4a7c15n;
  z = u64((z ^ (z >> 30n)) * 0xbf58476d1ce4e5b9n);
  z = u64((z ^ (z >> 27n)) * 0x94d049bb133111ebn);
  return z ^ (z >> 31n);
}
const movingBuckets = new Set([0, 1].flatMap(parity =>
  Array.from({ length: 32768 }, (_, i) => ({ id: i * 2 + parity, rank: rank(i * 2 + parity) }))
    .sort((a, b) => a.rank < b.rank ? -1 : 1).slice(16384).map(({ id }) => id)));
const moves = item => movingBuckets.has(Buffer.from(item.digest.hash.slice(0, 4), 'hex').readUInt16LE());
const moved = items.filter(moves);
const precopied = seed.filter(moves);
const lateMoved = late.filter(moves);
assert.ok(precopied.length && lateMoved.length && moved.length < items.length);

const active = new Set();
function kill(child) {
  if (child.pid && child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
}
process.on('exit', () => {
  for (const child of active) kill(child);
});
for (const event of ['SIGINT', 'SIGTERM']) process.once(event, () => process.exit(1));

async function start(dir, args, options = env) {
  const child = spawn(binary, args, { cwd: dir, env: options, stdio: ['ignore', 'pipe', 'inherit'] });
  active.add(child);
  const closed = once(child, 'close').finally(() => active.delete(child));
  let cas;
  async function stop() {
    cas?.close();
    kill(child);
    await closed;
  }
  const lines = createInterface({ input: child.stdout });
  try {
    const [address] = await Promise.race([
      once(lines, 'line', { signal: AbortSignal.timeout(10000) }),
      closed.then(() => { throw Error(`Server exited before listening in ${dir}`); })
    ]);
    assert.match(address, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
    cas = new ContentAddressableStorage(address, grpc.credentials.createInsecure(), { 'grpc.enable_retries': 0 });
    return { cas, port: address.split(':')[1], stop };
  } catch (error) {
    await stop().catch(() => {});
    throw error;
  } finally {
    lines.close();
    child.stdout.resume();
  }
}

async function checkBatches({ cas }, method, entries, present = () => true) {
  for (let offset = 0; offset < entries.length; offset += 8) {
    const batch = entries.slice(offset, offset + 8);
    const write = method === 'batchUpdateBlobs';
    const request = write ? { requests: batch } : { digests: batch.map(item => item.digest) };
    const { responses } = await promisify(cas[method].bind(cas))({ digestFunction: 1, ...request },
      { deadline: Date.now() + 10000 });
    assert.equal(responses.length, batch.length);
    for (const [i, item] of batch.entries()) {
      const response = responses[i];
      const expected = present(item);
      assert.deepEqual(response.digest, item.digest);
      assert.equal(response.status?.code ?? OK, expected ? OK : NOT_FOUND, `${method} ${item.digest.hash}`);
      if (!write) {
        assert.equal(response.compressor, 0);
        assert.ok(expected ? response.data.equals(item.data) : response.data.length === 0, item.digest.hash);
      }
    }
  }
}

async function trial(live) {
  const root = mkdtempSync(join(tmpdir(), 'forge-growth-load-'));
  const servers = [];
  function dir(name) {
    const path = join(root, name);
    mkdirSync(path, { mode: 0o700 });
    return path;
  }
  async function serve(path, args, options) {
    const server = await start(path, args, options);
    servers.push(server);
    return server;
  }
  try {
    const action = dir('actions');
    const sources = Array.from({ length: 6 }, (_, i) => dir(`source-${i}`));
    const targets = Array.from({ length: 3 }, (_, i) => dir(`target-${i}`));
    const owners = [];
    for (const path of sources) {
      owners.push(await serve(path, [path, '0'], live ? { ...env, FORGE_PREFILL_SOURCE: '1' } : env));
    }
    const ports = owners.map(owner => owner.port);
    const groups = [ports.slice(0, 3).join(','), ports.slice(3).join(',')];
    const router = await serve(action, ['cluster', action, '0', ...groups]);
    await checkBatches(router, 'batchUpdateBlobs', seed);

    // Discover distinct loopback ports while all old listeners are bound.
    const scratch = [];
    for (let i = 0; i < targets.length; i++) {
      const path = dir(`port-${i}`);
      scratch.push(await serve(path, [path, '0']));
    }
    await Promise.all(scratch.map(server => server.stop()));
    const added = scratch.map(server => server.port);
    const triple = added.join(',');
    async function transfer(command, args) {
      const began = performance.now();
      const run = runCommand(binary,
        [command, action, String(weight), triple, ...args, ...targets], {
          cwd: root, env: { ...env, FORGE_PREFILL_MIB_PER_SECOND: String(rate) },
          timeout: 120000, killSignal: 'SIGKILL', maxBuffer: 16384
        });
      active.add(run.child);
      try {
        const { stdout } = await run;
        return { ms: performance.now() - began, stdout: stdout.trim() };
      } finally {
        active.delete(run.child);
      }
    }

    let prefill = null;
    if (live) {
      const { ms, stdout } = await transfer('prefill', [String(budget)]);
      const result = /^copied=(\d+) logical_bytes=(\d+) budget_exhausted=false pages=\d+$/.exec(stdout);
      assert.ok(result, stdout);
      assert.deepEqual(result.slice(1).map(Number), [precopied.length, bytes(precopied)]);
      prefill = { ms, objects: precopied.length, logicalBytes: bytes(precopied) };
    }
    // Both paths get the same final writes. Only the staged path must catch them up.
    await checkBatches(router, 'batchUpdateBlobs', late);
    await router.stop();
    await Promise.all(owners.map(server => server.stop()));
    const offline = live ? lateMoved : moved;
    const { ms, stdout } = await transfer(live ? 'finish-growth' : 'grow', sources);
    const scanned = items.length * 3;
    assert.equal(stdout, `generation=2 scanned_entries=${scanned} moved_objects=${moved.length} ` +
      `logical_bytes=${bytes(moved)} copies=3 caught_up=${offline.length}`);

    for (const [i, path] of sources.entries()) await serve(path, [path, ports[i]]);
    const newOwners = [];
    for (const [i, path] of targets.entries()) newOwners.push(await serve(path, [path, added[i]]));
    const expanded = await serve(action, ['cluster', action, router.port, ...groups, triple]);
    await checkBatches(expanded, 'batchReadBlobs', items);
    for (const owner of newOwners) await checkBatches(owner, 'batchReadBlobs', items, moves);
    return { prefill, offline: { ms, objects: offline.length, logicalBytes: bytes(offline), scannedEntries: scanned } };
  } finally {
    try {
      await Promise.all(servers.map(server => server.stop()));
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  }
}

const fresh = await trial(false);
const staged = await trial(true);
// Logical bytes describe one copy of each digest. Offline times cover only the maintenance command.
console.log(JSON.stringify({ workload: 'native-growth-load-v1', weights: [1, 1, weight], replicas: 3,
  prefillMiBPerSecond: rate, seededObjects: seed.length, lateObjects: late.length, logicalBytes: bytes(items),
  movedObjects: moved.length, movedLogicalBytes: bytes(moved), fresh, staged }));
