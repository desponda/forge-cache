import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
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

assert.equal(process.argv.length, 3, 'Usage: node scripts/native-estimate.mjs PATH_TO_BINARY');
const binary = resolve(process.argv[2]);
const definitions = loader.loadSync('build/bazel/remote/execution/v2/remote_execution.proto', {
  includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true
});
const { ContentAddressableStorage } = grpc.loadPackageDefinition(definitions).build.bazel.remote.execution.v2;
const { OK, NOT_FOUND } = grpc.status;
const env = { PATH: process.env.PATH };
const exec = promisify(execFile);

// Independent reference: the two exact weight ratios need no quota rounding.
// Full sorts keep the lowest ranks, irrespective of the engine's selector.
function append(previous, kept) {
  const mask = (1n << 64n) - 1n;
  function score(id) {
    let z = (BigInt(kept.length + 1) << 32n) + BigInt(id) + 0x9e3779b97f4a7c15n;
    z = ((z ^ (z >> 30n)) * 0xbf58476d1ce4e5b9n) & mask;
    z = ((z ^ (z >> 27n)) * 0x94d049bb133111ebn) & mask;
    return z ^ (z >> 31n);
  }
  const next = previous.slice();
  for (const [group, count] of kept.entries()) {
    const candidates = [];
    for (const [id, owner] of previous.entries()) {
      if (owner === group) candidates.push({ id, score: score(id) });
    }
    candidates.sort((a, b) => a.score < b.score ? -1 : 1);
    for (const { id } of candidates.slice(count)) next[id] = kept.length;
  }
  return next;
}
const initial = Uint8Array.from({ length: 65536 }, (_, i) => i % 2);
const grown = append(initial, [16384, 16384]);
const proposed = append(grown, [8192, 8192, 16384]);
const bucket = item => Buffer.from(item.digest.hash.slice(0, 4), 'hex').readUInt16LE();
const moved = item => grown[bucket(item)] === 2;
const seed = Array.from({ length: 512 }, (_, i) => blob(Buffer.from(`growth-estimate-v1/${i}/` + 'x'.repeat(i % 193))));
const oldGroups = [0, 1].map((group, i) => seed.filter(item => initial[bucket(item)] === group)
  .slice(0, i === 0 ? 180 : 22));
assert.deepEqual(oldGroups.map(items => items.length), [180, 22]);
const all = oldGroups.flat();
assert.equal(new Set(all.map(item => item.digest.hash)).size, all.length);

const root = mkdtempSync(join(tmpdir(), 'forge-estimate-'));
const active = new Map();
process.on('exit', () => { for (const child of active.keys()) child.kill('SIGKILL'); });
for (const signal of ['SIGINT', 'SIGTERM']) process.once(signal, () => process.exit(1));

async function start(name, port = '0', groups = [], inventory = true) {
  const dir = join(root, name);
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  const child = spawn(binary, groups.length ? ['cluster', dir, port, ...groups] : [dir, port], {
    cwd: dir, env: !groups.length && inventory ? { ...env, FORGE_PREFILL_SOURCE: '1' } : env,
    stdio: ['ignore', 'pipe', 'inherit']
  });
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
      closed.then(() => assert.fail(`${name} exited before listening`))
    ]);
    assert.match(address, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
    cas = new ContentAddressableStorage(address, grpc.credentials.createInsecure(), {
      'grpc.enable_retries': 0, 'grpc.enable_http_proxy': 0
    });
    return {
      dir, port: address.split(':')[1], stop,
      call: (method, request) => promisify(cas[method].bind(cas))(
        { digestFunction: 1, ...request }, { deadline: Date.now() + 10000 })
    };
  } finally {
    lines.close();
    child.stdout.resume();
  }
}

async function put(owner, items) {
  for (let i = 0; i < items.length; i += 32) {
    const requests = items.slice(i, i + 32);
    const { responses } = await owner.call('batchUpdateBlobs', { requests });
    assert.deepEqual(responses.map(reply => reply.digest), requests.map(item => item.digest));
    assert.ok(responses.every(reply => (reply.status?.code ?? OK) === OK));
  }
}

async function verify(owner, items, present = () => true) {
  for (let i = 0; i < items.length; i += 32) {
    const page = items.slice(i, i + 32);
    const digests = page.map(item => item.digest);
    const { responses } = await owner.call('batchReadBlobs', { digests });
    assert.deepEqual(responses.map(reply => reply.digest), digests);
    for (const [i, item] of page.entries()) {
      const reply = responses[i];
      const expected = present(item);
      assert.equal(reply.compressor, 0);
      assert.equal(reply.status?.code ?? OK, expected ? OK : NOT_FOUND);
      assert.ok(expected ? reply.data.equals(item.data) : reply.data.length === 0, item.digest.hash);
    }
  }
}

async function command(...args) {
  const run = exec(binary, args, { cwd: root, env, timeout: 20000, killSignal: 'SIGKILL', maxBuffer: 8192 });
  active.set(run.child, async () => { run.child.kill('SIGKILL'); await run.catch(() => {}); });
  try { return (await run).stdout.trim(); } finally { active.delete(run.child); }
}
const estimate = async (dir, weight, group, max, cursor = 'start') =>
  JSON.parse(await command('estimate-growth', dir, weight, group, max, cursor));
const missingEstimate = error => error.code === 1 && error.stdout === '';
const invalidCursor = error => missingEstimate(error) && error.stderr.includes('invalid estimate cursor');
const volume = items => ({ rows: items.length, logical_bytes: items.reduce((n, item) => n + item.data.length, 0) });
const sort = items => items.slice().sort((a, b) => Buffer.compare(Buffer.from(a.digest.hash, 'hex'),
  Buffer.from(b.digest.hash, 'hex')));

function compare(page, rows, generation, weight, group, current, next) {
  const owned = rows.filter(item => current[bucket(item)] === group);
  const moving = volume(owned.filter(item => next[bucket(item)] !== group));
  const retained = volume(owned.filter(item => next[bucket(item)] === group));
  assert.deepEqual(page, { version: 1, inventory: 'live', generation, weight, group,
    scanned_rows: rows.length, historical_rows: rows.length - owned.length,
    current: volume(owned), moving, retained, destination_copies: 3,
    three_copy_logical_bytes: moving.logical_bytes * 3, next_cursor: page.next_cursor });
}

async function walk(dir, entries, generation, weight, group, limit, current, next) {
  const expected = sort(entries);
  let offset = 0, cursor = 'start', first;
  const total = { rows: 0, logical_bytes: 0 };
  do {
    const page = await estimate(dir, weight, group, limit, cursor);
    first ??= page;
    assert.ok(Number.isInteger(page.scanned_rows) && page.scanned_rows >= 0 && page.scanned_rows <= limit);
    compare(page, expected.slice(offset, offset + page.scanned_rows), generation, weight, group, current, next);
    total.rows += page.moving.rows;
    total.logical_bytes += page.moving.logical_bytes;
    offset += page.scanned_rows;
    if (page.next_cursor !== 'done') {
      assert.ok(page.scanned_rows > 0 && offset < expected.length);
      assert.match(page.next_cursor, /^[0-9a-f]{64}:[0-9a-f]{64}$/);
      assert.notEqual(page.next_cursor, cursor);
    }
    cursor = page.next_cursor;
  } while (cursor !== 'done');
  assert.equal(offset, expected.length);
  assert.deepEqual(total, volume(entries.filter(item => current[bucket(item)] === group && next[bucket(item)] !== group)));
  return { first, total };
}

try {
  const owners = await Promise.all(Array.from({ length: 6 }, (_, i) => start(`owner${i}`)));
  const ports = owners.map(owner => owner.port);
  const groups = [ports.slice(0, 3).join(','), ports.slice(3).join(',')];
  const router = await start('actions', '0', groups);
  const dir = router.dir;
  await walk(dir, [], 1, 2, 1, 128, initial, grown);

  // The first owner has more than one input page, but misses every fourth
  // digest. The other replicas supply those keys and overlap on others.
  const masks = [0b110, 0b001, 0b011, 0b101];
  const hasSeed = (slot, item, group) => Boolean(masks[oldGroups[group].indexOf(item) % 4] & (1 << slot));
  for (const [i, owner] of owners.entries()) {
    const group = Math.floor(i / 3);
    await put(owner, oldGroups[group].filter(item => hasSeed(i % 3, item, group)));
  }
  const members = readFileSync(join(dir, 'members.v1'));
  const [left, right] = await Promise.all([
    walk(dir, oldGroups[0], 1, 2, 0, 128, initial, grown),
    walk(dir, oldGroups[1], 1, 2, 1, 13, initial, grown)
  ]);
  assert.equal(left.first.scanned_rows, 128);
  const cursor = left.first.next_cursor;
  // Page size is deliberately independent of the cursor scope.
  compare(await estimate(dir, 2, 0, 1, cursor), sort(oldGroups[0]).slice(128, 129), 1, 2, 0, initial, grown);
  const altered = (cursor[0] === '0' ? '1' : '0') + cursor.slice(1);
  for (const [weight, group, token] of [[2, 0, altered], [1, 0, cursor], [2, 1, cursor]]) {
    await assert.rejects(estimate(dir, weight, group, 128, token), invalidCursor);
  }
  for (const [weight, group, limit] of [[0, 0, 128], [257, 0, 128], [2, 2, 128], [2, 0, 0], [2, 0, 129]]) {
    await assert.rejects(estimate(dir, weight, group, limit), missingEstimate);
  }
  const reordered = await start('reordered', '0', [ports.slice(0, 3).reverse().join(','), groups[1]]);
  await assert.rejects(estimate(reordered.dir, 2, 0, 128, cursor), invalidCursor);
  await reordered.stop();

  await owners[0].stop();
  await assert.rejects(estimate(dir, 2, 0, 128, cursor), missingEstimate);
  const substitute = await start('substitute', ports[0]);
  await assert.rejects(estimate(dir, 2, 0, 128, cursor), missingEstimate);
  await substitute.stop();
  owners[0] = await start('owner0', ports[0], [], false);
  await assert.rejects(estimate(dir, 2, 0, 128, cursor), missingEstimate);
  await owners[0].stop();
  owners[0] = await start('owner0', ports[0]);
  const retry = await estimate(dir, 2, 0, 128, cursor);
  compare(retry, sort(oldGroups[0]).slice(128), 1, 2, 0, initial, grown);
  assert.equal(retry.next_cursor, 'done');
  for (const [i, owner] of owners.entries()) {
    const group = Math.floor(i / 3);
    await verify(owner, oldGroups[group], item => hasSeed(i % 3, item, group));
  }
  assert.deepEqual(readFileSync(join(dir, 'members.v1')), members);

  const scratch = await Promise.all(Array.from({ length: 3 }, (_, i) => start(`scratch${i}`)));
  const newPorts = scratch.map(owner => owner.port);
  const triple = newPorts.join(',');
  const targets = newPorts.map((_, i) => join(root, `target${i}`));
  for (const path of targets) mkdirSync(path, { mode: 0o700 });
  await router.stop();
  await Promise.all([...owners, ...scratch].map(owner => owner.stop()));
  const actual = await command('grow', dir, 2, triple, ...owners.map(owner => owner.dir), ...targets);
  const count = left.total.rows + right.total.rows;
  const bytes = left.total.logical_bytes + right.total.logical_bytes;
  assert.match(actual, new RegExp(`^generation=2 scanned_entries=\\d+ moved_objects=${count} ` +
    `logical_bytes=${bytes} copies=3 caught_up=${count}$`));
  // Verify stale generation rejection before a single owner has restarted.
  await assert.rejects(estimate(dir, 2, 0, 128, cursor), invalidCursor);

  await Promise.all(ports.map((port, i) => start(`owner${i}`, port)));
  const newOwners = await Promise.all(newPorts.map((port, i) => start(`target${i}`, port)));
  const expanded = await start('actions', router.port, [...groups, triple]);
  for (const owner of newOwners) await verify(owner, all, moved);
  await verify(expanded, all);
  await walk(dir, oldGroups[0], 2, 4, 0, 47, grown, proposed);
  const sorted = sort(oldGroups[0]);
  const firstHistorical = sorted.findIndex(moved);
  assert.ok(firstHistorical >= 0 && firstHistorical < 128);
  const after = firstHistorical === 0 ? 'start' : (await estimate(dir, 4, 0, firstHistorical)).next_cursor;
  const historic = await estimate(dir, 4, 0, 1, after);
  assert.equal(historic.historical_rows, 1);
  compare(historic, [sorted[firstHistorical]], 2, 4, 0, grown, proposed);
  assert.notEqual(historic.next_cursor, 'done');
  compare(await estimate(dir, 4, 0, 1, historic.next_cursor), [sorted[firstHistorical + 1]], 2, 4, 0, grown, proposed);
  await walk(dir, all.filter(moved), 2, 4, 2, 128, grown, proposed);
  console.log(`Verified live estimate, stopped growth of ${count} objects (${bytes} logical bytes), and stale cursor refusal`);
} finally {
  const stopped = await Promise.allSettled([...active.values()].map(stop => stop()));
  rmSync(root, { recursive: true, force: true });
  for (const result of stopped) if (result.status === 'rejected') throw result.reason;
}
