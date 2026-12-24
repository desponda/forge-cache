// Verify reconciliation against a digest ledger and direct replica reads.
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { blob } from './lib/native-store.mjs';

assert.equal(process.argv.length, 3, 'Usage: node scripts/native-reconcile.mjs PATH_TO_BINARY');
const binary = resolve(process.argv[2]);
const definitions = loader.loadSync('build/bazel/remote/execution/v2/remote_execution.proto', {
  includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true
});
const { ContentAddressableStorage } = grpc.loadPackageDefinition(definitions).build.bazel.remote.execution.v2;
const { OK, NOT_FOUND, DATA_LOSS } = grpc.status;
const root = mkdtempSync(join(tmpdir(), 'forge-reconcile-'));
const actionDir = join(root, 'actions');
const env = { PATH: process.env.PATH };
const active = new Map();
process.on('exit', () => { for (const child of active.keys()) child.kill('SIGKILL'); });
for (const signal of ['SIGINT', 'SIGTERM']) process.once(signal, () => process.exit(1));

async function start(name, port = '0', shard) {
  const dir = join(root, name);
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  const child = spawn(binary, shard ? ['cluster', dir, port, shard] : [dir, port], {
    cwd: dir, env: shard ? env : { ...env, FORGE_PREFILL_SOURCE: '1' },
    stdio: ['ignore', 'pipe', 'inherit']
  });
  const closed = once(child, 'close');
  let client;
  async function stop() {
    client?.close();
    child.kill('SIGKILL');
    try { await closed; } finally { active.delete(child); }
  }
  active.set(child, stop);
  const lines = createInterface({ input: child.stdout });
  try {
    const [address] = await Promise.race([
      once(lines, 'line', { signal: AbortSignal.timeout(10000) }),
      closed.then(() => assert.fail(name + ' exited before listening'))
    ]);
    assert.match(address, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
    client = new ContentAddressableStorage(address, grpc.credentials.createInsecure(), { 'grpc.enable_retries': 0 });
    const rpc = (method, request) => promisify(client[method].bind(client))(
      { digestFunction: 1, ...request }, { deadline: Date.now() + 10000 });
    return {
      dir, port: address.split(':')[1], stop,
      write: requests => rpc('batchUpdateBlobs', { requests }),
      read: digests => rpc('batchReadBlobs', { digests })
    };
  } finally {
    lines.close();
    child.stdout.resume();
  }
}

async function put(server, items) {
  const { responses } = await server.write(items);
  assert.deepEqual(responses.map(item => item.digest), items.map(item => item.digest));
  assert.deepEqual(responses.map(item => item.status?.code ?? OK), items.map(() => OK));
}

async function copies(server, items) {
  const codes = [];
  for (let start = 0; start < items.length; start += 64) {
    const page = items.slice(start, start + 64);
    const digests = page.map(item => item.digest);
    const { responses } = await server.read(digests);
    assert.deepEqual(responses.map(item => item.digest), digests);
    for (const [i, reply] of responses.entries()) {
      const code = reply.status?.code ?? OK;
      assert.equal(reply.compressor, 0);
      assert.deepEqual(reply.data, code === OK ? page[i].data : Buffer.alloc(0));
      codes.push(code);
    }
  }
  return codes;
}

async function reconcile(cursor = 'start', limit = 128, generation = 1, directory = actionDir) {
  const { stdout } = await promisify(execFile)(binary, [
    'reconcile', directory, String(generation), '0', String(limit), cursor
  ], { cwd: root, env, timeout: 30000, killSignal: 'SIGKILL', maxBuffer: 4096 });
  const match = /^scanned=(\d+) verified=(\d+) repaired=(\d+) logical_bytes=(\d+) next_cursor=(\S+)\s*$/.exec(stdout);
  assert.ok(match, stdout);
  const [, scanned, verified, repaired, logicalBytes, next] = match;
  return { scanned: Number(scanned), verified: Number(verified), repaired: Number(repaired),
    logicalBytes: Number(logicalBytes), next };
}

async function pagination(router, owners, items) {
  for (const [slot, owner] of owners.entries()) {
    const seed = items.filter((_, i) => i % owners.length === slot);
    await put(owner, seed);
  }
  for (const [slot, owner] of owners.entries()) {
    assert.deepEqual(await copies(owner, items), items.map((_, i) => i % owners.length === slot ? OK : NOT_FOUND));
  }
  const [probe] = items;
  const [first, routed] = await Promise.all([reconcile(), copies(router, [probe])]);
  assert.deepEqual(routed, [OK]);
  assert.deepEqual([first.scanned, first.verified, first.repaired], [128, 128, 256]);
  assert.ok(!['start', 'done'].includes(first.next));

  // Every scanned key becomes fully replicated. Unscanned keys retain their
  // original single copy, regardless of how the opaque cursor encodes order.
  const afterFirst = await Promise.all(owners.map(owner => copies(owner, items)));
  const unprocessed = items.filter((_, i) => {
    const row = afterFirst.map(owner => owner[i]);
    if (row.every(code => code === OK)) return false;
    assert.deepEqual(row, owners.map((_, slot) => i % owners.length === slot ? OK : NOT_FOUND));
    return true;
  });
  assert.equal(unprocessed.length, 4);
  const sumBytes = rows => rows.reduce((total, item) => total + item.data.length, 0);
  const tail = { scanned: 4, verified: 4, repaired: 0, logicalBytes: sumBytes(unprocessed), next: 'done' };
  assert.equal(first.logicalBytes, sumBytes(items) - tail.logicalBytes);

  await assert.rejects(reconcile(first.next, 128, 2), { code: 1 });
  await assert.rejects(reconcile(first.next + '!'), { code: 1 });
  await assert.rejects(reconcile(first.next, 0), { code: 1 });
  await assert.rejects(reconcile(first.next, 129), { code: 1 });

  assert.deepEqual(await reconcile(first.next), { ...tail, repaired: 8 });
  for (const owner of owners) assert.deepEqual(await copies(owner, items), items.map(() => OK));

  assert.deepEqual(await reconcile(first.next), tail);
  const firstReplay = await reconcile();
  assert.deepEqual(firstReplay, { ...first, repaired: 0 });
  assert.deepEqual(await reconcile(firstReplay.next), tail);
  return { cursor: first.next, tail };
}

async function refuseWrongIdentity(router, owners, probe, { cursor, tail }) {
  // The same three stores in a different committed order still form a valid
  // generation-one cluster. Its scope cannot resume the original cursor.
  const reordered = await start('reordered', '0', owners.map(owner => owner.port).reverse().join(','));
  assert.deepEqual(await copies(reordered, [probe]), [OK]);
  await assert.rejects(reconcile(cursor, 128, 1, reordered.dir), { code: 1 });
  await reordered.stop();

  const port = owners[2].port;
  await owners[2].stop();
  const substitute = await start('substitute', port);
  const foundOnlyOnSubstitute = blob(Buffer.from('data outside pinned membership'));
  await put(substitute, [foundOnlyOnSubstitute]);
  await assert.rejects(reconcile(cursor), { code: 1 });
  assert.deepEqual(await copies(router, [probe]), [OK]);
  for (const owner of owners.slice(0, 2)) assert.deepEqual(await copies(owner, [foundOnlyOnSubstitute]), [NOT_FOUND]);
  assert.deepEqual(await copies(substitute, [probe]), [NOT_FOUND]);
  await substitute.stop();
  owners[2] = await start('owner2', port);
  assert.deepEqual(await reconcile(cursor), tail);
}

async function refuseCorruptReplica(router, owners) {
  const item = blob(Buffer.from('unique reconciliation bit flip fixture'));
  // A healthy source and a missing destination appear before the corrupt
  // member in replica order. The missing member must stay missing.
  await put(owners[0], [item]);
  await put(owners[2], [item]);
  const segmentPath = join(owners[2].dir, 'payload.v1.seg');
  const port = owners[2].port;
  await owners[2].stop();
  const corrupted = readFileSync(segmentPath);
  const offset = corrupted.indexOf(item.data);
  assert.ok(offset >= 0 && offset === corrupted.lastIndexOf(item.data));
  corrupted[offset] ^= 1;
  writeFileSync(segmentPath, corrupted);
  owners[2] = await start('owner2', port);

  assert.deepEqual(await copies(owners[2], [item]), [DATA_LOSS]);
  assert.deepEqual(await copies(owners[1], [item]), [NOT_FOUND]);

  // The target can occur on either page. Earlier pages contain only healthy
  // fully replicated keys and must make no writes.
  const sweep = async () => {
    const first = await reconcile();
    assert.equal(first.repaired, 0);
    assert.ok(!['start', 'done'].includes(first.next));
    await reconcile(first.next);
  };
  await assert.rejects(sweep(), { code: 1 });
  assert.deepEqual(await copies(owners[0], [item]), [OK]);
  assert.deepEqual(await copies(owners[1], [item]), [NOT_FOUND]);
  assert.deepEqual(await copies(owners[2], [item]), [DATA_LOSS]);
  assert.deepEqual(readFileSync(segmentPath), corrupted);
  assert.deepEqual(await copies(router, [item]), [OK]);
}

try {
  const owners = await Promise.all(Array.from({ length: 3 }, (_, i) => start('owner' + i)));
  const router = await start('actions', '0', owners.map(owner => owner.port).join(','));
  const items = Array.from({ length: 132 }, (_, i) => blob(Buffer.from('reconciliation-ledger-' + i)));
  const resume = await pagination(router, owners, items);
  await refuseWrongIdentity(router, owners, items[0], resume);
  await refuseCorruptReplica(router, owners);
  console.log('Verified 132 distinct keys, 264 repairs, bounded cursor replay, pinned identity and corrupt-copy refusal');
} finally {
  await Promise.all([...active.values()].map(stop => stop()));
  rmSync(root, { recursive: true, force: true });
}
