import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { mkdirSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { blob } from './lib/native-store.mjs';

assert.equal(process.argv.length, 3, 'Usage: node scripts/native-growth-plan-load.mjs BINARY');
const binary = resolve(process.argv[2]);
const defs = loader.loadSync('build/bazel/remote/execution/v2/remote_execution.proto', {
  includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true
});
const { ContentAddressableStorage } = grpc.loadPackageDefinition(defs).build.bazel.remote.execution.v2;
const { OK, NOT_FOUND } = grpc.status;
const exec = promisify(execFile);
const env = { PATH: process.env.PATH, FORGE_MAX_BYTES: String(32 << 20),
  FORGE_MAX_OBJECTS: '2048', FORGE_MAX_PARTS: '4096' };
const bucketCount = 65536;
const layouts = [{ initial: 2, weights: [1, 7, 2] }, { initial: 4, weights: [5, 5, 23] }];
const profiles = ['uniform', 'prefix'];
const seeds = [0, 1, 2];
const objectsPerPanel = 24;

// Award every seat from zero using exact integer cross-products. The service
// starts at proportional floors and uses selection instead of fully sorting.
function apportion(weights) {
  const seats = weights.map(() => 0);
  for (let i = 0; i < bucketCount; i++) {
    let winner = 0;
    for (let group = 1; group < weights.length; group++) {
      if (weights[group] * (seats[winner] + 1) > weights[winner] * (seats[group] + 1)) winner = group;
    }
    seats[winner]++;
  }
  return seats;
}

function rank(id, groups) {
  const mask = (1n << 64n) - 1n;
  let value = (BigInt(groups) << 32n) + BigInt(id) + 0x9e3779b97f4a7c15n;
  value = ((value ^ (value >> 30n)) * 0xbf58476d1ce4e5b9n) & mask;
  value = ((value ^ (value >> 27n)) * 0x94d049bb133111ebn) & mask;
  return value ^ (value >> 31n);
}

function initialMap(groups) {
  return { weights: Array(groups).fill(1), counts: Array(groups).fill(bucketCount / groups),
    buckets: Uint8Array.from({ length: bucketCount }, (_, id) => id % groups) };
}

function append(old, weight) {
  const weights = [...old.weights, weight];
  const counts = apportion(weights);
  const buckets = old.buckets.slice();
  const released = old.weights.map(() => 0);
  const incoming = old.weights.length;
  for (let group = 0; group < incoming; group++) {
    const candidates = [];
    for (const [id, owner] of old.buckets.entries()) {
      if (owner === group) candidates.push({ id, rank: rank(id, weights.length) });
    }
    assert.ok(counts[group] <= candidates.length);
    candidates.sort((a, b) => a.rank < b.rank ? -1 : 1);
    for (const { id } of candidates.slice(counts[group])) {
      assert.equal(buckets[id], group);
      buckets[id] = incoming;
      released[group]++;
    }
  }
  const observed = weights.map(() => 0);
  for (const [id, group] of buckets.entries()) {
    assert.ok(group === old.buckets[id] || group === incoming);
    observed[group]++;
  }
  assert.deepEqual(observed, counts);
  return { weights, counts, buckets, released };
}

function synthetic(layout, generation, profile, seed, index) {
  const hot = profile === 'prefix' && index % 4 !== 3;
  const size = profile === 'uniform' ? [1024, 4096, 16384][index % 3] : hot ? 16384 : 1024;
  for (let nonce = 0; nonce < 256; nonce++) {
    const label = `forge-growth-shape-v1/${layout}/${generation}/${profile}/${seed}/${index}/${nonce}`;
    const request = blob(createHash('shake256', { outputLength: size }).update(label).digest());
    const bucket = Buffer.from(request.digest.hash.slice(0, 4), 'hex').readUInt16LE();
    if (!hot || bucket % 8 === 3 * seed) return { request, bucket, profile, seed, size, readUnits: hot ? 32 : 1 };
  }
  throw Error('fixture rejected all 256 nonces');
}

const sum = (items, property = 'size') => items.reduce((total, item) => total + item[property], 0);
const load = items => ({ objects: items.length, logicalBytes: sum(items) });
const active = new Map();
process.on('exit', () => { for (const child of active.keys()) child.kill('SIGKILL'); });
for (const signal of ['SIGINT', 'SIGTERM']) process.once(signal, () => process.exit(1));

async function serve(dir, port = '0', groups = []) {
  const args = groups.length ? ['cluster', dir, port, ...groups] : [dir, port];
  const child = spawn(binary, args, { cwd: dir, env, stdio: ['ignore', 'pipe', 'inherit'] });
  const closed = once(child, 'close');
  let cas;
  async function stop() {
    cas?.close();
    if (child.pid && child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
    try { await closed; } finally { active.delete(child); }
  }
  active.set(child, stop);
  const lines = createInterface({ input: child.stdout });
  try {
    const [address] = await Promise.race([
      once(lines, 'line', { signal: AbortSignal.timeout(10000) }),
      closed.then(() => assert.fail(`Server exited before listening in ${dir}`))
    ]);
    assert.match(address, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
    cas = new ContentAddressableStorage(address, grpc.credentials.createInsecure(), {
      'grpc.enable_retries': 0, 'grpc.enable_http_proxy': 0
    });
    return { dir, port: address.split(':')[1], stop, call: (method, request) =>
      promisify(cas[method].bind(cas))({ digestFunction: 1, ...request }, { deadline: Date.now() + 10000 }) };
  } finally {
    lines.close();
    child.stdout.resume();
  }
}

async function command(cwd, ...args) {
  const run = exec(binary, args, { cwd, env, timeout: 60000, killSignal: 'SIGKILL', maxBuffer: 8192 });
  active.set(run.child, async () => { run.child.kill('SIGKILL'); await run.catch(() => {}); });
  try { return (await run).stdout.trim(); } finally { active.delete(run.child); }
}

async function batches(server, method, items, present = () => true) {
  const write = method === 'batchUpdateBlobs';
  for (let i = 0; i < items.length; i += 16) {
    const page = items.slice(i, i + 16);
    const digests = page.map(item => item.request.digest);
    const request = write ? { requests: page.map(item => item.request) } : { digests };
    const { responses } = await server.call(method, request);
    assert.deepEqual(responses.map(reply => reply.digest), digests);
    for (const [i, item] of page.entries()) {
      const expected = present(item);
      const reply = responses[i];
      assert.equal(reply.status?.code ?? OK, expected ? OK : NOT_FOUND, `${server.port}/${item.bucket}`);
      if (!write) {
        assert.equal(reply.compressor, 0);
        assert.ok(expected ? reply.data.equals(item.request.data) : reply.data.length === 0, item.request.digest.hash);
      }
    }
  }
}

function verifyCommittedMaps(action, history) {
  if (history.length === 1) return; // v1 commits only the initial layout manifest and identities.
  const membership = readFileSync(join(action, 'members.v1'));
  assert.equal(membership.subarray(0, 17).toString(), 'forge-members-v2\0');
  const hash = createHash('sha256').update(readFileSync(join(action, 'placement.v1')))
    .update(membership.subarray(0, -32));
  for (const map of history) {
    const weights = Buffer.alloc(map.weights.length * 2);
    for (const [i, weight] of map.weights.entries()) weights.writeUInt16LE(weight, i * 2);
    hash.update(weights).update(map.buckets);
  }
  assert.deepEqual(membership.subarray(-32), hash.digest(), 'committed placement history differs from oracle');
}

function panels(items, map, moved) {
  return profiles.map(profile => {
    const samples = seeds.map(seed => {
      const entries = items.filter(item => item.profile === profile && item.seed === seed);
      const moving = moved === null ? null : entries.filter(item => moved(item));
      const byGroup = map.weights.map((_, group) => {
        const assigned = entries.filter(item => map.buckets[item.bucket] === group);
        return { ...load(assigned), readUnits: sum(assigned, 'readUnits') };
      });
      return { seed, ...load(entries), byGroup, moving: moving === null ? null : load(moving),
        maxGroupByteShare: Math.max(...byGroup.map(value => value.logicalBytes)) / sum(entries),
        maxGroupReadShare: Math.max(...byGroup.map(value => value.readUnits)) / sum(entries, 'readUnits'),
        movingByteShare: moving === null ? null : sum(moving) / sum(entries) };
    });
    const range = field => {
      const values = samples.map(panel => panel[field]);
      return values[0] === null ? null : [Math.min(...values), Math.max(...values)];
    };
    return { profile, samples, minMaxGroupByteShare: range('maxGroupByteShare'),
      minMaxGroupReadShare: range('maxGroupReadShare'), minMaxMovingByteShare: range('movingByteShare') };
  });
}

async function run(layout) {
  const root = mkdtempSync(join(tmpdir(), 'forge-growth-shape-'));
  function directory(name) {
    const path = join(root, name);
    mkdirSync(path, { mode: 0o700 });
    return path;
  }
  try {
    const action = directory('actions');
    const dirs = Array.from({ length: layout.initial * 3 }, (_, i) => directory(`owner-${i}`));
    const ports = [], owners = [];
    for (const dir of dirs) {
      const owner = await serve(dir);
      owners.push(owner);
      ports.push(owner.port);
    }
    const triples = Array.from({ length: layout.initial }, (_, i) => ports.slice(i * 3, i * 3 + 3).join(','));
    let router = await serve(action, '0', triples);
    let current = initialMap(layout.initial);
    const history = [current];
    const report = [];
    const items = [], digests = new Set();

    async function inspect() {
      const stdout = await command(root, 'inspect-cluster', action);
      assert.equal(stdout, [`generation=${history.length}`, ...current.weights.map((weight, group) =>
        `group=${group} ports=${triples[group]} weight=${weight} buckets=${current.counts[group]}`)].join('\n'));
      verifyCommittedMaps(action, history);
    }

    async function seedAndAudit(growth) {
      const wave = profiles.flatMap(profile => seeds.flatMap(seed => Array.from({ length: objectsPerPanel }, (_, i) => {
        const item = synthetic(layout.initial, history.length, profile, seed, i);
        assert.ok(!digests.has(item.request.digest.hash));
        digests.add(item.request.digest.hash);
        return { ...item, residents: [current.buckets[item.bucket]] };
      })));
      await batches(router, 'batchUpdateBlobs', wave);
      items.push(...wave);
      await batches(router, 'batchReadBlobs', items);
      for (const [i, owner] of owners.entries()) {
        await batches(owner, 'batchReadBlobs', items, item => item.residents.includes(Math.floor(i / 3)));
      }
      report.push({ generation: history.length, growth, unique: load(items),
        groups: triples.map((triple, group) => {
          const assigned = items.filter(item => current.buckets[item.bucket] === group);
          const resident = items.filter(item => item.residents.includes(group));
          return { ownerPorts: triple.split(',').map(Number), weight: current.weights[group], buckets: current.counts[group],
            currentPerOwner: load(assigned), residentPerOwner: load(resident), modeledGroupReadUnits: sum(assigned, 'readUnits') };
        }), panels: panels(items, current, null) });
    }

    await inspect();
    await seedAndAudit(null);
    for (const weight of layout.weights) {
      const next = append(current, weight);
      const incoming = current.weights.length;
      const preview = await command(root, 'plan-growth', action, weight);
      assert.equal(preview, `generation=${history.length} weights=[${next.weights.join(', ')}] ` +
        `moved_buckets=${next.counts[incoming]} total_buckets=${bucketCount} from_groups=[${next.released.join(', ')}]`);
      await inspect(); // A preview must leave the committed layout intact.

      const scratch = [];
      for (let i = 0; i < 3; i++) scratch.push(await serve(directory(`port-${incoming}-${i}`)));
      const extraPorts = scratch.map(owner => owner.port);
      const extraDirs = extraPorts.map((_, i) => directory(`owner-${incoming * 3 + i}`));
      const triple = extraPorts.join(',');
      await router.stop();
      await Promise.all([...owners, ...scratch].map(owner => owner.stop()));

      const isMoving = item => next.buckets[item.bucket] === incoming;
      const moving = items.filter(isMoving);
      const expectedScans = items.reduce((total, item) => total + 3 * item.residents.length, 0);
      const growth = { weight, releasedBucketsByGroup: next.released, scannedRows: expectedScans,
        moving: load(moving), threeCopyLogicalBytes: 3 * sum(moving),
        movedAgainObjects: moving.filter(item => item.residents.length > 1).length,
        movingByGroup: current.weights.map((_, group) => load(moving.filter(item => current.buckets[item.bucket] === group))),
        inputPanels: panels(items, current, isMoving) };
      const stdout = await command(root, 'grow', action, weight, triple, ...dirs, ...extraDirs);
      assert.equal(stdout, `generation=${history.length + 1} scanned_entries=${expectedScans} ` +
        `moved_objects=${moving.length} logical_bytes=${sum(moving)} copies=3 caught_up=${moving.length}`);
      for (const item of moving) item.residents.push(incoming);
      current = next;
      history.push(current);
      triples.push(triple);
      dirs.push(...extraDirs);
      ports.push(...extraPorts);
      await inspect();
      owners.length = 0;
      for (const [i, dir] of dirs.entries()) owners.push(await serve(dir, ports[i]));
      router = await serve(action, router.port, triples);
      await seedAndAudit(growth);
    }
    assert.ok(report.some(row => row.growth?.movedAgainObjects > 0), 'fixture must revisit historical assignments');
    return { layout, generations: report };
  } finally {
    const stopped = await Promise.allSettled([...active.values()].map(stop => stop()));
    rmSync(root, { recursive: true, force: true });
    for (const result of stopped) if (result.status === 'rejected') throw result.reason;
  }
}

assert.deepEqual(apportion([1, 1, 1]), [21846, 21845, 21845]);
const results = [];
for (const layout of layouts) results.push(await run(layout));
console.log(JSON.stringify({ workload: 'native-growth-shape-v1', objectsPerPanelPerGeneration: objectsPerPanel,
  seeds, destinationCopies: 3, layouts: results }));
