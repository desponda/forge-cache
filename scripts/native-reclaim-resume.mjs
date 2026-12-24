// Kill batch reclaim at its durable debug checkpoint and exercise both cursor retry paths.
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, statfsSync, watch } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, dirname, join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { blob, digest } from './lib/native-store.mjs';

assert.equal(process.argv.length, 3, 'Usage: node scripts/native-reclaim-resume.mjs DEBUG_BINARY');
const binary = resolve(process.argv[2]);
process.env.no_grpc_proxy = '127.0.0.1';
const env = { PATH: process.env.PATH, FORGE_MAX_BYTES: String(16 << 20), FORGE_MAX_PARTS: '4096' };
const command = promisify(execFile);
const execOptions = { env, timeout: 30000, killSignal: 'SIGKILL', maxBuffer: 16384 };
const definitions = loader.loadSync('build/bazel/remote/execution/v2/remote_execution.proto', {
  includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true
});
const { ActionCache, ContentAddressableStorage } =
  grpc.loadPackageDefinition(definitions).build.bazel.remote.execution.v2;
const { OK, NOT_FOUND } = grpc.status;
const root = mkdtempSync(join(tmpdir(), 'forge-reclaim-resume-'));
const children = new Set();
const stops = new Set();
const chunkBytes = 4096;
const shared = Buffer.alloc(256 << 10, 7);
const logicalBytes = shared.length + chunkBytes;

function spawnTracked(args, options) {
  const child = spawn(binary, args, { cwd: root, ...options });
  children.add(child);
  const closed = once(child, 'close').finally(() => children.delete(child));
  return { child, closed };
}

process.once('exit', () => {
  for (const child of children) if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
});
for (const event of ['SIGINT', 'SIGTERM']) process.once(event, () => process.exit(1));

function directory(name) {
  const dir = join(root, name);
  mkdirSync(dir, { mode: 0o700 });
  return dir;
}

async function start(dir, port = '0', { triples, inventory = false } = {}) {
  const args = triples ? ['cluster', dir, port, ...triples] : [dir, port];
  const { child, closed } = spawnTracked(args, {
    env: inventory ? { ...env, FORGE_INVENTORY_PORT: '0' } : env,
    stdio: ['ignore', 'pipe', 'inherit']
  });
  const clients = [];
  async function stop() {
    for (const client of clients) client.close();
    child.kill('SIGTERM');
    const timer = setTimeout(() => child.kill('SIGKILL'), 10000);
    try {
      assert.deepEqual(await closed, [0, null], 'expected graceful shutdown for a fixture server');
    } finally {
      clearTimeout(timer);
      stops.delete(stop);
    }
  }
  stops.add(stop);
  const lines = createInterface({ input: child.stdout });
  try {
    const [line] = await Promise.race([
      once(lines, 'line', { signal: AbortSignal.timeout(10000) }),
      closed.then(() => { throw Error('server exited before listening'); })
    ]);
    const [address, dashboard] = line.split(' inventory=');
    const local = /^127\.0\.0\.1:[1-9]\d{0,4}$/;
    assert.match(address, local);
    if (inventory) assert.match(dashboard, local);
    else assert.equal(dashboard, undefined);
    const actualPort = address.split(':')[1];
    if (port !== '0') assert.equal(actualPort, port);
    const connect = Service => {
      const client = new Service(address, grpc.credentials.createInsecure(), { 'grpc.enable_retries': 0 });
      clients.push(client);
      return (method, body) => promisify(client[method].bind(client))(
        { digestFunction: 1, ...body }, { deadline: Date.now() + 10000 });
    };
    return { port: actualPort, dashboard, cas: connect(ContentAddressableStorage), ac: connect(ActionCache), stop };
  } finally {
    lines.close();
    child.stdout.resume();
  }
}

async function batches(server, method, items, expected = items) {
  const write = method === 'batchUpdateBlobs';
  const hits = new Set(expected.map(item => item.digest.hash));
  for (let i = 0; i < items.length; i += 8) {
    const batch = items.slice(i, i + 8);
    const digests = batch.map(item => item.digest);
    const { responses } = await server.cas(method, write ? { requests: batch } : { digests });
    assert.deepEqual(responses.map(r => r.digest), digests);
    for (const [j, item] of batch.entries()) {
      const hit = hits.has(item.digest.hash);
      const response = responses[j];
      assert.equal(response.status?.code ?? OK, hit ? OK : NOT_FOUND, item.digest.hash);
      if (!write) {
        assert.equal(response.compressor, 0);
        assert.ok(response.data.equals(hit ? item.data : Buffer.alloc(0)), item.digest.hash);
      }
    }
  }
}

function objects() {
  const prefix = [], retained = [], late = [];
  // Independent 1:2 placement oracle. Sort all 65,536 SplitMix64 ranks for
  // the append of group two. The lowest 21,845 stay, ending at this rank.
  const lastKeptRank = 0x5504ab3b9c702b1an;
  for (let nonce = 0; nonce < 4096 && (!prefix.length || retained.length < 128 || late.length < 3); nonce++) {
    const suffix = Buffer.alloc(chunkBytes);
    suffix.writeUInt32LE(nonce);
    const item = blob(Buffer.concat([shared, suffix]));
    const key = Buffer.from(item.digest.hash, 'hex');
    let rank = (2n << 32n) + BigInt(key.readUInt16LE()) + 0x9e3779b97f4a7c15n;
    rank = BigInt.asUintN(64, (rank ^ (rank >> 30n)) * 0xbf58476d1ce4e5b9n);
    rank = BigInt.asUintN(64, (rank ^ (rank >> 27n)) * 0x94d049bb133111ebn);
    rank ^= rank >> 31n;
    if (rank <= lastKeptRank) {
      if (key[0] >= 32 && key[0] < 224 && retained.length < 128) retained.push(item);
    } else {
      if (key[0] < 32 && !prefix.length) prefix.push(item);
      if (key[0] >= 224 && late.length < 3) late.push(item);
    }
  }
  assert.deepEqual([prefix.length, retained.length, late.length], [1, 128, 3]);
  const byKey = (a, b) => Buffer.compare(Buffer.from(a.digest.hash, 'hex'), Buffer.from(b.digest.hash, 'hex'));
  return { prefix: prefix[0], retained: retained.sort(byKey), late: late.sort(byKey) };
}

const { prefix, retained, late } = objects();
const moved = [prefix, ...late];
// The interrupted victim occupies the final extent. The first two physical
// private chunks become adjacent interior gaps after the retry.
const items = [prefix, late[1], ...retained, late[2], late[0]];
const originalPayload = Buffer.concat([shared, ...items.map(item => item.data.subarray(shared.length))]);
const action = { actionDigest: digest(Buffer.from('forge-reclaim-resume-v1/action')) };
const actionOutputs = [prefix, late[0], retained[0]];
const actionResult = {
  outputFiles: actionOutputs.map((item, i) => ({ path: i + '.o', digest: item.digest })),
  stdoutDigest: late[1].digest, exitCode: 3
};

function files(dir) {
  return Object.fromEntries([['segment', 'payload.v1.seg'], ['index', 'index.v1.redb']].map(([kind, name]) => {
    const { size, blocks } = statSync(join(dir, name));
    return [kind, { lengthBytes: size, allocatedBytes: blocks * 512 }];
  }));
}

function assertPayload(dir, expected) {
  assert.ok(readFileSync(join(dir, 'payload.v1.seg')).equals(expected), 'unexpected source segment bytes');
}

async function inventory(owner, expected, end = shared.length + expected.length * chunkBytes, tail = 0) {
  const indexed = shared.length + expected.length * chunkBytes;
  const totals = {
    objects: expected.length, actions: 0, chunks: expected.length + 1, segmentBytes: end,
    indexedBytes: indexed, gapBytes: end - indexed, actionBytes: 0
  };
  const rows = [];
  let cursor = null;
  let snapshot;
  for (let page = 0; page < Math.ceil(items.length / 32); page++) {
    const query = cursor ? '?cursor=' + encodeURIComponent(cursor) : '';
    const response = await fetch('http://' + owner.dashboard + '/api/inventory' + query, {
      redirect: 'error', signal: AbortSignal.timeout(5000)
    });
    assert.equal(response.status, 200);
    const state = await response.json();
    snapshot ??= state.snapshot;
    assert.equal(state.snapshot, snapshot);
    assert.deepEqual(state.totals, totals);
    assert.equal(state.capacity.counts.casParts, String(expected.length * 2));
    assert.equal(state.capacity.charges.tailBytes, String(tail));
    assert.equal(state.capacity.observedFileLengths.segmentBytes, String(end + tail));
    rows.push(...state.items);
    cursor = state.nextCursor;
    if (cursor === null) break;
  }
  assert.equal(cursor, null);
  const hashes = expected.map(item => item.digest.hash).sort();
  assert.deepEqual(rows, hashes.map(hash => ({ hash, kind: 'cas', sizeBytes: logicalBytes, parts: 2, actionSizeBytes: null })));
  return { totals, tailBytes: tail, hashes };
}

async function run(args) {
  return (await command(binary, args, { cwd: root, ...execOptions })).stdout;
}

function summary(stdout, { mode, port, scanned, victims, pages, boundary }) {
  const lines = stdout.trim().split('\n');
  const fields = Object.fromEntries(lines.pop().split(' ').map(field => field.split('=')));
  assert.deepEqual(lines, victims.map(item => `digest=${item.digest.hash} size=${logicalBytes}`));
  assert.deepEqual(fields, {
    mode, generation: '2', source_port: port, scanned: String(scanned), victims: String(victims.length),
    logical_bytes: String(victims.length * logicalBytes),
    ...(pages === undefined ? {} : { pages: String(pages), source_audits: victims.length ? '1' : '0' }),
    next_cursor: fields.next_cursor
  });
  if (boundary) {
    assert.match(fields.next_cursor, /^[a-f0-9]{64}:[a-f0-9]{64}$/);
    assert.equal(fields.next_cursor.slice(65), boundary.digest.hash);
  } else {
    assert.equal(fields.next_cursor, 'done');
  }
  return fields.next_cursor;
}

function waitForCheckpoint(path, signal) {
  return new Promise((resolve, reject) => {
    let file;
    let finished = false;
    const parent = watch(dirname(path), (_, name) => {
      if (!name || name === basename(path)) check();
    });
    function finish(error, marker) {
      if (finished) return;
      finished = true;
      parent.close();
      file?.close();
      signal.removeEventListener('abort', abort);
      if (error) reject(error);
      else resolve(marker);
    }
    function abort() {
      finish(signal.reason);
    }
    function check() {
      if (finished) return;
      try {
        // Arm the file watcher before reading, so a create event followed
        // by only a partial marker cannot cause a missed notification.
        if (!file) {
          file = watch(path, check);
          file.on('error', finish);
        }
        const marker = readFileSync(path, 'utf8');
        if (marker.endsWith('\n')) finish(null, marker.trimEnd());
      } catch (error) {
        if (error.code !== 'ENOENT') finish(error);
      }
    }
    parent.on('error', finish);
    signal.addEventListener('abort', abort, { once: true });
    if (signal.aborted) abort();
    else check();
  });
}

async function interrupt(args, checkpoint, duringPause) {
  const controller = new AbortController();
  const marker = waitForCheckpoint(checkpoint, AbortSignal.any([controller.signal, AbortSignal.timeout(10000)]));
  const { child, closed } = spawnTracked(args, {
    env: { ...env, FORGE_TEST_RECLAIM_PAUSE: checkpoint },
    stdio: ['pipe', 'pipe', 'inherit']
  });
  let stdout = '';
  child.stdout.setEncoding('utf8');
  child.stdout.on('data', data => { stdout = (stdout + data).slice(-16384); });
  try {
    const observed = await Promise.race([
      marker, closed.then(() => { throw Error('reclaim exited before the debug checkpoint'); })
    ]);
    assert.equal(observed, `reclaim_committed=${late[0].digest.hash}`);
    await duringPause();
    assert.equal(child.exitCode, null);
    assert.equal(child.signalCode, null);
    assert.ok(child.kill('SIGKILL'));
    assert.deepEqual(await closed, [null, 'SIGKILL']);
    assert.equal(stdout, '', 'interrupted apply must not publish a continuation');
  } finally {
    controller.abort();
    child.kill('SIGKILL');
    await closed;
    child.stdin.destroy();
  }
}

async function verifyAction(router) {
  const result = await router.ac('getActionResult', action);
  assert.deepEqual({
    outputFiles: result.outputFiles.map(({ path, digest }) => ({ path, digest })),
    stdoutDigest: result.stdoutDigest, exitCode: result.exitCode
  }, actionResult);
  await batches(router, 'batchReadBlobs', [...actionOutputs, late[1]]);
}

async function fixture() {
  const paths = Array.from({ length: 6 }, (_, i) => directory('owner-' + i));
  const actionDir = directory('actions');
  const old = [];
  const scratch = [];
  for (const path of paths.slice(0, 3)) old.push(await start(path));
  for (let i = 0; i < 3; i++) scratch.push(await start(directory('scratch-' + i)));
  const ports = [...old, ...scratch].map(owner => owner.port);
  const triples = [ports.slice(0, 3).join(','), ports.slice(3).join(',')];
  await Promise.all(scratch.map(owner => owner.stop()));
  let router = await start(actionDir, '0', { triples: triples.slice(0, 1) });
  await batches(router, 'batchUpdateBlobs', items);
  await router.ac('updateActionResult', { ...action, actionResult });
  await router.stop();
  await Promise.all(old.map(owner => owner.stop()));
  assert.match(await run(['grow', actionDir, '2', triples[1], ...paths]), /generation=2 .*moved_objects=4 /);
  const configs = ['placement.v1', 'members.v1'].map(file => join(actionDir, file));
  const original = configs.map(file => readFileSync(file));
  const evidence = [];

  for (const [i, retry] of ['one-page', 'batch'].entries()) {
    const port = ports[i];
    const source = paths[i];
    const args = (mode, cursor, pages, victims = pages === undefined ? 8 : 64) => [
      pages === undefined ? 'reclaim' : 'reclaim-batch', mode, actionDir, '2', port,
      String(victims), ...(pages === undefined ? [] : [String(pages)]), cursor, ...paths
    ];
    assertPayload(source, originalPayload);
    const before = files(source);
    const input = summary(await run(args('apply', 'start', undefined, 1)), {
      mode: 'apply', port, scanned: 1, victims: [prefix], boundary: prefix
    });
    const firstPage = summary(await run(args('preview', input, 1)), {
      mode: 'preview', port, scanned: 128, victims: [], pages: 1, boundary: retained.at(-1)
    });
    assert.equal(firstPage.slice(0, 64), input.slice(0, 64));

    await interrupt(args('apply', input, 2), join(root, 'commit-' + i), async () => {
      await assert.rejects(run(args('preview', input, 1)), { code: 1, stderr: /lock|WouldBlock|temporarily unavailable/i });
    });
    const afterKill = files(source);
    assertPayload(source, originalPayload);
    const survivors = [...retained, ...late.slice(1)];
    const owners = [];
    for (const [j, path] of paths.entries()) owners.push(await start(path, ports[j], { inventory: j === i }));
    const recovered = await inventory(owners[i], survivors, originalPayload.length - chunkBytes, chunkBytes);
    await batches(owners[i], 'batchReadBlobs', items, survivors);
    for (const target of owners.slice(3)) await batches(target, 'batchReadBlobs', moved);
    router = await start(actionDir, '0', { triples });
    await verifyAction(router);
    await router.stop();
    await Promise.all(owners.map(owner => owner.stop()));

    if (retry === 'one-page') {
      const next = summary(await run(args('apply', input)), {
        mode: 'apply', port, scanned: 128, victims: [], boundary: retained.at(-1)
      });
      assert.equal(next, firstPage);
      summary(await run(args('apply', next)), { mode: 'apply', port, scanned: 2, victims: late.slice(1) });
    } else {
      summary(await run(args('apply', input, 2)), { mode: 'apply', port, scanned: 130, victims: late.slice(1), pages: 2 });
    }
    summary(await run(args('apply', input, 2)), { mode: 'apply', port, scanned: 128, victims: [], pages: 1 });
    const afterRetry = files(source);
    assertPayload(source, originalPayload);
    const reopened = await start(source, port, { inventory: true });
    await inventory(reopened, retained, originalPayload.length - 2 * chunkBytes, 2 * chunkBytes);
    await reopened.stop();

    assert.equal(await run(['maintenance', 'trim', source]), `reclaimed_bytes=${2 * chunkBytes}\n`);
    const afterTrim = files(source);
    assert.equal(afterTrim.segment.lengthBytes, originalPayload.length - 2 * chunkBytes);
    assert.equal(await run(['maintenance', 'compact', source]),
      `moved_bytes=${2 * chunkBytes} reclaimed_bytes=${2 * chunkBytes}\n`);
    const afterCompact = files(source);
    assert.equal(afterCompact.segment.lengthBytes, originalPayload.length - 4 * chunkBytes);
    evidence.push({
      retry, checkpointPage: 2, checkpointDigest: late[0].digest.hash, recovered,
      space: { before, afterKill, afterRetry, afterTrim, afterCompact }
    });
  }
  assert.deepEqual(evidence[0].recovered, evidence[1].recovered);

  const final = [];
  const owners = [];
  for (const [i, dir] of paths.entries()) {
    const owner = await start(dir, ports[i], { inventory: true });
    owners.push(owner);
    const expected = i < 2 ? retained : i === 2 ? items : moved;
    final.push(await inventory(owner, expected));
    await batches(owner, 'batchReadBlobs', items, expected);
  }
  router = await start(actionDir, '0', { triples });
  await verifyAction(router);
  assert.deepEqual(configs.map(path => readFileSync(path)), original);
  await router.stop();
  await Promise.all(owners.map(owner => owner.stop()));
  console.log(JSON.stringify({
    fixture: 'reclaim-resume-v1', platform: process.platform, arch: process.arch, node: process.version,
    filesystemType: statfsSync(root).type, cases: evidence, finalInventories: final, actionResult
  }));
}

try {
  await fixture();
} finally {
  try {
    const cleanup = await Promise.allSettled([...stops].map(stop => stop()));
    for (const result of cleanup) if (result.status === 'rejected') throw result.reason;
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
}
