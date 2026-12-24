// Exercise page and victim boundaries with immutable copies left by real weighted growth.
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
import { blob, digest } from './lib/native-store.mjs';

assert.equal(process.argv.length, 3, 'Usage: node scripts/native-reclaim-batch.mjs BINARY');
const binary = resolve(process.argv[2]);
process.env.no_grpc_proxy = '127.0.0.1';
const env = { PATH: process.env.PATH, FORGE_MAX_BYTES: String(16 << 20), FORGE_MAX_PARTS: '4096' };
const command = promisify(execFile);
const { OK, NOT_FOUND } = grpc.status;
const defs = loader.loadSync('build/bazel/remote/execution/v2/remote_execution.proto', {
  includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true
});
const { ActionCache, ContentAddressableStorage } =
  grpc.loadPackageDefinition(defs).build.bazel.remote.execution.v2;

const root = mkdtempSync(join(tmpdir(), 'forge-reclaim-batch-'));
const processes = new Set();
const stops = new Set();
function kill(child) {
  if (child.pid && child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
}
process.once('exit', () => { for (const child of processes) kill(child); });
for (const event of ['SIGINT', 'SIGTERM']) process.once(event, () => process.exit(1));

async function serve(dir, port = '0', triples = []) {
  const args = triples.length ? ['cluster', dir, port, ...triples] : [dir, port];
  const child = spawn(binary, args, { env, stdio: ['ignore', 'pipe', 'inherit'] });
  processes.add(child);
  const closed = once(child, 'close').finally(() => processes.delete(child));
  const clients = [];
  async function stop() {
    for (const client of clients) client.close();
    kill(child);
    await closed;
    stops.delete(stop);
  }
  stops.add(stop);
  const lines = createInterface({ input: child.stdout });
  try {
    const [address] = await Promise.race([
      once(lines, 'line', { signal: AbortSignal.timeout(10000) }),
      closed.then(() => { throw Error('server exited before listening'); })
    ]);
    assert.match(address, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
    const actualPort = address.split(':')[1];
    if (port !== '0') assert.equal(actualPort, port);
    const connect = Service => {
      const client = new Service(address, grpc.credentials.createInsecure(), { 'grpc.enable_retries': 0 });
      clients.push(client);
      return (method, body) => promisify(client[method].bind(client))(
        { digestFunction: 1, ...body }, { deadline: Date.now() + 10000 });
    };
    return { port: actualPort, cas: connect(ContentAddressableStorage), ac: connect(ActionCache), stop };
  } finally {
    lines.close();
    child.stdout.resume();
  }
}

async function batches(server, write, items, expected = items) {
  const hits = new Set(expected.map(item => item.digest.hash));
  for (let i = 0; i < items.length; i += 8) {
    const batch = items.slice(i, i + 8);
    const digests = batch.map(item => item.digest);
    const { responses } = write
      ? await server.cas('batchUpdateBlobs', { requests: batch })
      : await server.cas('batchReadBlobs', { digests });
    assert.deepEqual(responses.map(response => response.digest), digests);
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

function data() {
  const early = [], stayed = [], late = [];
  const shared = Buffer.alloc(256 << 10, 7);
  // Independent 1:2 placement oracle. The lowest 21,845 SplitMix64 ranks
  // of all 65,536 buckets stay. The last retained rank from sorting is fixed.
  const lastKeptRank = 0x5504ab3b9c702b1an;
  for (let nonce = 0; nonce < 4096 && (early.length < 10 || stayed.length < 118 || late.length < 2); nonce++) {
    const suffix = Buffer.alloc(4096);
    suffix.writeUInt32LE(nonce);
    const item = blob(Buffer.concat([shared, suffix]));
    const key = Buffer.from(item.digest.hash, 'hex');
    let rank = (2n << 32n) + BigInt(key.readUInt16LE()) + 0x9e3779b97f4a7c15n;
    rank = BigInt.asUintN(64, (rank ^ (rank >> 30n)) * 0xbf58476d1ce4e5b9n);
    rank = BigInt.asUintN(64, (rank ^ (rank >> 27n)) * 0x94d049bb133111ebn);
    rank ^= rank >> 31n;
    if (rank <= lastKeptRank) {
      if (key[0] >= 32 && key[0] < 224 && stayed.length < 118) stayed.push(item);
    } else {
      if (key[0] < 32 && early.length < 10) early.push(item);
      if (key[0] >= 224 && late.length < 2) late.push(item);
    }
  }
  const byKey = (a, b) => Buffer.compare(Buffer.from(a.digest.hash, 'hex'), Buffer.from(b.digest.hash, 'hex'));
  assert.deepEqual([early.length, stayed.length, late.length], [10, 118, 2]);
  return [early.sort(byKey), stayed.sort(byKey), late.sort(byKey)];
}

async function run(args) {
  return (await command(binary, args, {
    cwd: root, env, timeout: 60000, killSignal: 'SIGKILL', maxBuffer: 16384
  })).stdout;
}

async function expectBrokenReport(args) {
  const child = spawn(binary, args, { cwd: root, env, stdio: ['ignore', 'pipe', 'pipe'] });
  processes.add(child);
  const closed = once(child, 'close').finally(() => processes.delete(child));
  const exited = once(child, 'exit');
  child.stdout.destroy();
  child.stderr.setEncoding('utf8');
  let stderr = '';
  child.stderr.on('data', data => { stderr += data; });
  const timer = setTimeout(() => kill(child), 10000);
  try {
    assert.deepEqual(await exited, [1, null]);
    await closed;
    assert.match(stderr, /apply committed 1 removal/i);
    assert.match(stderr, /retry from the input cursor/i);
  } finally {
    clearTimeout(timer);
    kill(child);
    await closed;
  }
}

function summary(stdout, { mode, port, scanned, victims, pages, boundary }) {
  const lines = stdout.trim().split('\n');
  const counts = Object.fromEntries(lines.pop().split(' ').map(field => field.split('=')));
  assert.deepEqual(lines, victims.map(({ digest }) => `digest=${digest.hash} size=${digest.sizeBytes}`));
  assert.deepEqual(counts, {
    mode, generation: '2', source_port: port, scanned: String(scanned), victims: String(victims.length),
    logical_bytes: String(victims.reduce((sum, item) => sum + item.data.length, 0)),
    ...(pages === undefined ? {} : { pages: String(pages), source_audits: victims.length ? '1' : '0' }),
    next_cursor: counts.next_cursor
  });
  if (boundary) {
    assert.match(counts.next_cursor, /^[a-f0-9]{64}:[a-f0-9]{64}$/);
    assert.equal(counts.next_cursor.slice(65), boundary.digest.hash);
  } else {
    assert.equal(counts.next_cursor, 'done');
  }
  return counts.next_cursor;
}

async function fixture() {
  const directory = name => {
    const dir = join(root, name);
    mkdirSync(dir, { mode: 0o700 });
    return dir;
  };
  const paths = Array.from({ length: 6 }, (_, i) => directory('owner-' + i));
  const actionDir = directory('actions');
  const [early, stayed, late] = data();
  const moved = [...early, ...late];
  const items = [...early, ...stayed, ...late];
  const action = { actionDigest: digest(Buffer.from('reclaim-batch-fixture')) };
  const outputs = [early[0], stayed[0], late[1]].map((item, i) => ({ path: i + '.o', digest: item.digest }));
  const owners = [];
  const scratch = [];
  for (const dir of paths.slice(0, 3)) owners.push(await serve(dir));
  for (let i = 0; i < 3; i++) scratch.push(await serve(directory('scratch-' + i)));
  const ports = [...owners, ...scratch].map(owner => owner.port);
  const triples = [ports.slice(0, 3).join(','), ports.slice(3).join(',')];
  await Promise.all(scratch.map(owner => owner.stop()));
  let router = await serve(actionDir, '0', triples.slice(0, 1));
  await batches(router, true, items);
  await router.ac('updateActionResult', { ...action, actionResult: { outputFiles: outputs } });
  await Promise.all([router, ...owners].map(server => server.stop()));

  assert.match(await run(['grow', actionDir, '2', triples[1], ...paths]), /generation=2 .*moved_objects=12 /);
  const segment = dir => join(dir, 'payload.v1.seg');
  const initial = paths.slice(0, 2).map(dir => readFileSync(segment(dir)));
  const configs = ['placement.v1', 'members.v1'].map(file => join(actionDir, file));
  const original = configs.map(file => readFileSync(file));
  const batch = (mode, victims, pages, cursor = 'start', port = ports[0]) => run([
    'reclaim-batch', mode, actionDir, '2', port, String(victims), String(pages), cursor, ...paths
  ]);

  for (const victims of [0, 65]) await assert.rejects(batch('apply', victims, 1), { code: 1, stderr: /victim budget/ });
  for (const pages of [0, 17]) await assert.rejects(batch('apply', 1, pages), { code: 1, stderr: /page budget/ });
  const held = await serve(paths[5], ports[5]);
  await assert.rejects(batch('apply', 64, 16), { code: 1, stderr: new RegExp('owner ' + ports[5]) });
  await held.stop();

  const legacy = await run(['reclaim', 'preview', actionDir, '2', ports[0], '8', 'start', ...paths]);
  const legacyCursor = summary(legacy, {
    mode: 'preview', port: ports[0], scanned: 8, victims: early.slice(0, 8), boundary: early[7]
  });
  summary(await batch('preview', 64, 2, legacyCursor), {
    mode: 'preview', port: ports[0], scanned: 122, victims: [...early.slice(8), ...late], pages: 1
  });
  summary(await batch('preview', 1, 16), {
    mode: 'preview', port: ports[0], scanned: 1, victims: early.slice(0, 1), pages: 1, boundary: early[0]
  });
  const cursor = summary(await batch('preview', 64, 1), {
    mode: 'preview', port: ports[0], scanned: 128, victims: early, pages: 1, boundary: stayed.at(-1)
  });
  await assert.rejects(batch('preview', 64, 1, cursor, ports[1]), { code: 1, stderr: /different membership or source/ });
  summary(await batch('preview', 64, 1, cursor), {
    mode: 'preview', port: ports[0], scanned: 2, victims: late, pages: 1
  });
  summary(await batch('preview', 64, 2), { mode: 'preview', port: ports[0], scanned: 130, victims: moved, pages: 2 });
  let source = await serve(paths[0], ports[0]);
  await batches(source, false, items);
  await source.stop();

  // The first page and the first victim on page two may commit. The last
  // victim must survive when its third current copy is missing.
  await run(['maintenance', 'evict', paths[5], late[1].digest.hash]);
  await assert.rejects(batch('apply', 64, 2), error => {
    assert.equal(error.code, 1);
    assert.match(error.stderr, new RegExp('current replica 6 for ' + late[1].digest.hash));
    assert.equal(error.stdout, '');
    return true;
  });
  source = await serve(paths[0], ports[0]);
  await batches(source, false, items, [...stayed, late[1]]);
  await source.stop();
  const target = await serve(paths[5], ports[5]);
  await batches(target, true, [late[1]]);
  await target.stop();

  summary(await batch('apply', 64, 2), { mode: 'apply', port: ports[0], scanned: 119, victims: [late[1]], pages: 1 });
  summary(await batch('apply', 64, 2), { mode: 'apply', port: ports[0], scanned: 118, victims: [], pages: 1 });
  const applyCursor = summary(await batch('apply', 64, 1, 'start', ports[1]), {
    mode: 'apply', port: ports[1], scanned: 128, victims: early, pages: 1, boundary: stayed.at(-1)
  });
  summary(await batch('apply', 64, 1, applyCursor, ports[1]), {
    mode: 'apply', port: ports[1], scanned: 2, victims: late, pages: 1
  });
  await expectBrokenReport(['reclaim', 'apply', actionDir, '2', ports[2], '1', 'start', ...paths]);
  await expectBrokenReport(['reclaim-batch', 'apply', actionDir, '2', ports[2], '1', '2', 'start', ...paths]);
  for (const [i, dir] of paths.slice(0, 2).entries()) assert.ok(readFileSync(segment(dir)).equals(initial[i]));
  assert.deepEqual(configs.map(file => readFileSync(file)), original);

  for (const [i, dir] of paths.entries()) {
    owners[i] = await serve(dir, ports[i]);
    await batches(owners[i], false, items, i < 2 ? stayed : i === 2 ? items.slice(2) : moved);
  }
  router = await serve(actionDir, '0', triples);
  await batches(router, false, items);
  const result = await router.ac('getActionResult', action);
  assert.deepEqual(result.outputFiles.map(({ path, digest }) => ({ path, digest })), outputs);
  console.log('verified bounded pages, shared payload, three current copies, and partial batch recovery');
}

try {
  await fixture();
} finally {
  try {
    await Promise.all([...stops].map(stop => stop()));
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
}
