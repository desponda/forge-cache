import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, statfsSync } from 'node:fs';
import { availableParallelism, cpus, release, tmpdir, totalmem } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { blob, digest } from './lib/native-store.mjs';

const [, , path, pairs = '1', profile = 'small'] = process.argv;
assert.ok(path && /^[1-4]$/.test(pairs) && ['small', 'shared'].includes(profile) && process.argv.length <= 5,
  'Usage: node scripts/native-reclaim-batch-load.mjs BINARY [PAIRS=1..4] [small|shared]');
const binary = resolve(path);
const small = profile === 'small';
const workloadVersion = 'native-reclaim-batch-cost-v1';
process.env.no_grpc_proxy = '127.0.0.1';
const environment = {
  platform: process.platform, arch: process.arch, release: release(), node: process.version,
  cpu: cpus()[0]?.model ?? null, availableCpus: availableParallelism(), memoryBytes: totalmem(),
  filesystemType: statfsSync(tmpdir()).type,
  binarySha256: createHash('sha256').update(readFileSync(binary)).digest('hex')
};
const env = {
  PATH: process.env.PATH, FORGE_MAX_BYTES: String(16 << 20),
  FORGE_MAX_OBJECTS: '1024', FORGE_MAX_PARTS: '4096'
};
const command = promisify(execFile);
const definitions = loader.loadSync('build/bazel/remote/execution/v2/remote_execution.proto', {
  includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true
});
const { ActionCache, ContentAddressableStorage } =
  grpc.loadPackageDefinition(definitions).build.bazel.remote.execution.v2;
const { OK, NOT_FOUND } = grpc.status;
const addressPattern = /^127\.0\.0\.1:[1-9]\d{0,4}$/;

const sharedChunkBytes = small ? 0 : 256 << 10;
const sharedReferencesPerObject = small ? 0 : 2;
const partsPerObject = sharedReferencesPerObject + 1;
const privateChunkBytes = 4096;
const prefix = Buffer.alloc(sharedChunkBytes * sharedReferencesPerObject, 7);
const objectBytes = prefix.length + privateChunkBytes;
function object(nonce) {
  const suffix = Buffer.alloc(privateChunkBytes);
  suffix.writeUInt32LE(nonce);
  return blob(Buffer.concat([prefix, suffix]));
}

// Independent placement vectors for a 1:2 append. Sort all 65,536 bucket
// ranks using SplitMix64((2 << 32) | bucket). The lowest 21,845 stay.
function sharedWorkload() {
  return {
    kept: [0, 4, 11, 15, 19, 20, 21, 22, 24, 25, 28, 29, 35, 39, 41, 44, 49, 50, 52, 53, 58, 61, 65, 66].map(object),
    moved: [1, 2, 3, 5, 6, 7, 8, 9, 10, 12, 13, 14, 16, 17, 18, 23].map(object)
  };
}

function smallWorkload() {
  // The rank of the last retained bucket from the independent full sort.
  const maxKeptRank = 0x5504ab3b9c702b1an;
  const lower = [];
  const upper = [];
  const moved = [];
  for (let nonce = 0; nonce < 4096 && (lower.length < 64 || upper.length < 176 || moved.length < 16); nonce++) {
    const item = object(nonce);
    const key = Buffer.from(item.digest.hash, 'hex');
    const bucket = BigInt(key.readUInt16LE());
    let rank = (2n << 32n) + bucket + 0x9e3779b97f4a7c15n;
    rank = BigInt.asUintN(64, (rank ^ (rank >> 30n)) * 0xbf58476d1ce4e5b9n);
    rank = BigInt.asUintN(64, (rank ^ (rank >> 27n)) * 0x94d049bb133111ebn);
    rank ^= rank >> 31n;
    if (rank <= maxKeptRank) {
      if (key[0] < 128 && lower.length < 64) lower.push(item);
      if (key[0] >= 128 && upper.length < 176) upper.push(item);
    } else if (key[0] < 128 && moved.length < 16) {
      moved.push(item);
    }
  }
  assert.deepEqual([lower.length, upper.length, moved.length], [64, 176, 16]);
  return { kept: [...lower, ...upper], moved };
}

const { kept, moved } = small ? smallWorkload() : sharedWorkload();
const interior = moved.slice(0, 8);
const tail = moved.slice(8);
const seed = [...interior, ...kept, ...tail];
const movingKeys = new Set(moved.map(item => item.digest.hash));
const actionLabel = small ? 'native-reclaim-small-cost-v1/action' : 'forge-reclaim-cost-v1/action';
const action = { actionDigest: digest(Buffer.from(actionLabel)) };
const outputs = [kept[0], interior[0], tail[0]].map((item, i) => ({ path: i + '.o', digest: item.digest }));
const actionResult = { outputFiles: outputs, stdoutDigest: moved[1].digest, exitCode: 3 };
const workload = {
  weights: [1, 2], owners: 6, measuredOwner: 0, sourceObjects: seed.length, objectsKept: kept.length,
  historicalObjects: moved.length, objectBytes, sharedChunkBytes, sharedReferencesPerObject, privateChunkBytes
};

const processes = new Set();
const kill = child => {
  if (child.pid && child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
};
process.once('exit', () => { for (const child of processes) kill(child); });
for (const event of ['SIGINT', 'SIGTERM']) process.once(event, () => process.exit(1));

async function start(dir, port = '0', { triples, inventory = false } = {}) {
  const args = triples ? ['cluster', dir, port, ...triples] : [dir, port];
  const child = spawn(binary, args, {
    env: inventory ? { ...env, FORGE_INVENTORY_PORT: '0' } : env,
    stdio: ['ignore', 'pipe', 'inherit']
  });
  processes.add(child);
  const closed = once(child, 'close').finally(() => processes.delete(child));
  const clients = [];
  async function stop() {
    for (const client of clients) client.close();
    kill(child);
    await closed;
  }
  const lines = createInterface({ input: child.stdout });
  try {
    const [line] = await Promise.race([
      once(lines, 'line', { signal: AbortSignal.timeout(10000) }),
      closed.then(() => { throw Error('server exited before listening'); })
    ]);
    const [address, dashboard] = line.split(' inventory=');
    assert.match(address, addressPattern);
    if (inventory) assert.match(dashboard, addressPattern);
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
  } catch (error) {
    await stop();
    throw error;
  } finally {
    lines.close();
    child.stdout.resume();
  }
}

async function batches(server, method, objects, expected = objects) {
  const writing = method === 'batchUpdateBlobs';
  const present = new Set(expected.map(item => item.digest.hash));
  const batchSize = small ? 32 : 4;
  for (let i = 0; i < objects.length; i += batchSize) {
    const batch = objects.slice(i, i + batchSize);
    const request = writing ? { requests: batch } : { digests: batch.map(item => item.digest) };
    const { responses } = await server.cas(method, request);
    assert.deepEqual(responses.map(response => response.digest), batch.map(item => item.digest));
    for (const [j, item] of batch.entries()) {
      const hit = present.has(item.digest.hash);
      const response = responses[j];
      assert.equal(response.status?.code ?? OK, hit ? OK : NOT_FOUND, item.digest.hash);
      if (!writing) {
        assert.equal(response.compressor, 0);
        assert.deepEqual(response.data, hit ? item.data : Buffer.alloc(0), item.digest.hash);
      }
    }
  }
}

const byHash = entries => entries.map(item => item.digest.hash).sort();
const indexedBytes = objects => sharedChunkBytes + objects.length * privateChunkBytes;
async function inventory(owner, expected, end = indexedBytes(expected), tailBytes = 0) {
  const hashes = byHash(expected);
  const indexed = indexedBytes(expected);
  const expectedTotals = {
    objects: expected.length, actions: 0, chunks: expected.length + Number(!small), segmentBytes: end,
    indexedBytes: indexed, gapBytes: end - indexed, actionBytes: 0
  };
  const rows = [];
  let cursor = null;
  let snapshot;
  for (let page = 0; page < Math.ceil(seed.length / 32); page++) {
    const query = cursor ? '?cursor=' + encodeURIComponent(cursor) : '';
    const response = await fetch('http://' + owner.dashboard + '/api/inventory' + query, {
      redirect: 'error', signal: AbortSignal.timeout(5000)
    });
    assert.equal(response.status, 200);
    const state = await response.json();
    snapshot ??= state.snapshot;
    assert.equal(state.snapshot, snapshot);
    assert.deepEqual(state.totals, expectedTotals);
    assert.equal(state.capacity.counts.casParts, String(partsPerObject * expected.length));
    assert.equal(state.capacity.charges.tailBytes, String(tailBytes));
    assert.equal(state.capacity.observedFileLengths.segmentBytes, String(end + tailBytes));
    rows.push(...state.items);
    cursor = state.nextCursor;
    if (cursor === null) break;
  }
  assert.equal(cursor, null);
  assert.deepEqual(rows, hashes.map(hash => ({
    hash, kind: 'cas', sizeBytes: objectBytes, parts: partsPerObject, actionSizeBytes: null
  })));
  return { totals: expectedTotals, parts: partsPerObject * expected.length, tailBytes, hashes };
}

const fields = line => Object.fromEntries(line.split(' ').map(part => part.split('=')));
const sourceFiles = dir => Object.fromEntries([
  ['segment', 'payload.v1.seg'], ['index', 'index.v1.redb']
].map(([kind, name]) => {
  const { size, blocks } = statSync(join(dir, name));
  return [kind, { lengthBytes: size, allocatedBytes: blocks * 512 }];
}));

async function run(dir, args) {
  const began = performance.now();
  const { stdout } = await command(binary, args, {
    cwd: dir, env, timeout: 30000, killSignal: 'SIGKILL', maxBuffer: 16384
  });
  return { lines: stdout.trim().split('\n'), elapsedMs: performance.now() - began };
}

const configs = {
  onePage: { command: 'reclaim', maxVictims: 8, maxPages: 1 },
  batch: { command: 'reclaim-batch', maxVictims: 64, maxPages: 16 }
};

const sourceKeys = byHash(seed);
const expectedMoved = byHash(moved);

function checkResult({ lines }, mode, port, batch, keys, scanned, pages, lastKey) {
  const summary = fields(lines.at(-1));
  assert.deepEqual(lines.slice(0, -1), keys.map(hash => `digest=${hash} size=${objectBytes}`));
  assert.deepEqual(summary, {
    mode, generation: '2', source_port: port, scanned: String(scanned),
    victims: String(keys.length), logical_bytes: String(keys.length * objectBytes),
    ...(batch ? { pages: String(pages), source_audits: keys.length ? '1' : '0' } : {}),
    next_cursor: summary.next_cursor
  });
  if (lastKey === undefined) {
    assert.equal(summary.next_cursor, 'done');
  } else {
    assert.match(summary.next_cursor, /^[a-f0-9]{64}:[a-f0-9]{64}$/);
    assert.equal(summary.next_cursor.slice(65), lastKey);
  }
  return summary.next_cursor;
}

function planInvocation(startRow, { maxVictims, maxPages }) {
  const keys = [];
  let row = startRow;
  let pages = 0;
  do {
    const end = Math.min(row + 128, sourceKeys.length);
    while (row < end && keys.length < maxVictims) {
      const key = sourceKeys[row++];
      if (movingKeys.has(key)) keys.push(key);
    }
    pages++;
  } while (pages < maxPages && row < sourceKeys.length && keys.length < maxVictims);
  return { keys, row, pages };
}

function runReclaim(root, actionDir, paths, port, config, mode, cursor) {
  const { command, maxVictims, maxPages } = config;
  const limits = command === 'reclaim-batch' ? [maxVictims, maxPages] : [maxVictims];
  return run(root, [command, mode, actionDir, '2', port, ...limits.map(String), cursor, ...paths]);
}

async function pass(reclaim, config, port, scope, cursor = 'start', startRow = 0) {
  const removed = [];
  const commands = [];
  let row = startRow;
  const batch = config.command === 'reclaim-batch';
  const began = performance.now();
  do {
    const expected = planInvocation(row, config);
    const result = await reclaim(config, 'apply', cursor);
    const scanned = expected.row - row;
    const boundary = expected.row < sourceKeys.length ? sourceKeys[expected.row - 1] : undefined;
    cursor = checkResult(result, 'apply', port, batch, expected.keys, scanned, expected.pages, boundary);
    if (cursor !== 'done') assert.equal(cursor.slice(0, 64), scope);
    commands.push({
      elapsedMs: result.elapsedMs, scanned, pages: expected.pages, victims: expected.keys.length,
      auditedSourceObjects: expected.keys.length ? seed.length - removed.length : 0
    });
    removed.push(...expected.keys);
    row = expected.row;
  } while (cursor !== 'done');
  const wallMs = performance.now() - began;
  return {
    wallMs, childWallMs: commands.reduce((sum, cmd) => sum + cmd.elapsedMs, 0), commands,
    scanned: row - startRow,
    inventoryPages: commands.reduce((sum, cmd) => sum + cmd.pages, 0),
    sourceAudits: commands.filter(cmd => cmd.victims > 0).length,
    modeledSourceAuditLogicalBytes: objectBytes * commands.reduce((sum, cmd) => sum + cmd.auditedSourceObjects, 0),
    logicalBytesRemoved: removed.length * objectBytes, removed
  };
}

async function trial(strategy) {
  const root = mkdtempSync(join(tmpdir(), 'forge-reclaim-batch-load-'));
  const stops = new Set();
  function directory(name) {
    const dir = join(root, name);
    mkdirSync(dir, { mode: 0o700 });
    return dir;
  }
  async function serve(dir, port, options) {
    const server = await start(dir, port, options);
    stops.add(server.stop);
    return server;
  }
  async function stop(server) {
    await server.stop();
    stops.delete(server.stop);
  }
  try {
    const actionDir = directory('actions');
    const paths = Array.from({ length: 6 }, (_, i) => directory('owner-' + i));
    const old = [];
    const scratch = [];
    for (const dir of paths.slice(0, 3)) old.push(await serve(dir));
    for (let i = 0; i < 3; i++) scratch.push(await serve(directory('port-' + i)));
    const ports = [...old, ...scratch].map(owner => owner.port);
    const triples = [ports.slice(0, 3).join(','), ports.slice(3).join(',')];
    await Promise.all(scratch.map(stop));
    let router = await serve(actionDir, '0', { triples: triples.slice(0, 1) });
    await batches(router, 'batchUpdateBlobs', seed);
    await router.ac('updateActionResult', { ...action, actionResult });
    await Promise.all([router, ...old].map(stop));

    const grow = await run(root, ['grow', actionDir, '2', triples[1], ...paths]);
    const growth = fields(grow.lines.at(-1));
    assert.deepEqual(growth, {
      generation: '2', scanned_entries: String(seed.length * 3), moved_objects: String(moved.length),
      logical_bytes: String(moved.length * objectBytes), copies: '3', caught_up: String(moved.length)
    });
    const metadata = ['placement.v1', 'members.v1'].map(name => join(actionDir, name));
    const originalMetadata = metadata.map(file => readFileSync(file));

    const initialInventories = [];
    for (const [i, dir] of paths.entries()) {
      const owner = await serve(dir, ports[i], { inventory: true });
      initialInventories.push(await inventory(owner, i < 3 ? seed : moved));
      await stop(owner);
    }
    const source = paths[0];
    const segment = join(source, 'payload.v1.seg');
    const originalSegment = readFileSync(segment);
    assert.deepEqual(originalSegment, Buffer.concat([
      prefix.subarray(0, sharedChunkBytes), ...seed.map(item => item.data.subarray(prefix.length))
    ]));
    const port = ports[0];
    const config = configs[strategy];
    const reclaim = (opts, mode, cursor) => runReclaim(root, actionDir, paths, port, opts, mode, cursor);
    const firstVictim = expectedMoved[0];
    const lastVictim = expectedMoved.at(-1);
    const probe = await reclaim({ ...configs.onePage, maxVictims: 1 }, 'preview', 'start');
    const firstRowCount = sourceKeys.indexOf(firstVictim) + 1;
    const scope = checkResult(probe, 'preview', port, false, [firstVictim], firstRowCount, 1, firstVictim).slice(0, 64);
    const suffixStart = sourceKeys.indexOf(lastVictim) + 1;

    const empty = await pass(reclaim, config, port, scope, scope + ':' + 'f'.repeat(64), sourceKeys.length);
    assert.equal(empty.commands.length, 1);
    assert.equal(empty.scanned, 0);
    assert.deepEqual(empty.removed, []);
    const scanOnly = await pass(reclaim, config, port, scope, scope + ':' + lastVictim, suffixStart);
    assert.deepEqual(scanOnly.removed, []);
    assert.equal(scanOnly.scanned, sourceKeys.length - suffixStart);
    assert.equal(scanOnly.sourceAudits, 0);

    const before = sourceFiles(source);
    const reclamation = await pass(reclaim, config, port, scope);
    const afterApply = sourceFiles(source);
    assert.deepEqual(reclamation.removed, expectedMoved);
    assert.equal(reclamation.scanned, seed.length);
    if (strategy === 'batch') {
      assert.equal(reclamation.commands.length, 1);
      assert.equal(reclamation.sourceAudits, 1);
      assert.equal(reclamation.inventoryPages, small ? 2 : 1);
    }
    assert.ok(readFileSync(segment).equals(originalSegment));

    const trimmedBytes = tail.length * privateChunkBytes;
    const compactedBytes = interior.length * privateChunkBytes;
    const opened = await serve(source, ports[0], { inventory: true });
    const afterApplyInventory = await inventory(opened, kept, before.segment.lengthBytes - trimmedBytes, trimmedBytes);
    await stop(opened);

    const trim = await run(root, ['maintenance', 'trim', source]);
    assert.deepEqual(trim.lines, [`reclaimed_bytes=${trimmedBytes}`]);
    const afterTrim = sourceFiles(source);
    assert.equal(before.segment.lengthBytes - afterTrim.segment.lengthBytes, trimmedBytes);

    const compact = await run(root, ['maintenance', 'compact', source]);
    assert.deepEqual(compact.lines, [`moved_bytes=${compactedBytes} reclaimed_bytes=${compactedBytes}`]);
    const afterCompact = sourceFiles(source);
    assert.equal(afterTrim.segment.lengthBytes - afterCompact.segment.lengthBytes, compactedBytes);

    const owners = [];
    const finalInventories = [];
    for (const [i, dir] of paths.entries()) {
      const owner = await serve(dir, ports[i], { inventory: true });
      owners.push(owner);
      const expected = i === 0 ? kept : i < 3 ? seed : moved;
      finalInventories.push(await inventory(owner, expected));
      await batches(owner, 'batchReadBlobs', seed, expected);
    }
    router = await serve(actionDir, '0', { triples });
    await batches(router, 'batchReadBlobs', seed);
    const result = await router.ac('getActionResult', action);
    const checkedAction = {
      outputFiles: result.outputFiles.map(({ path, digest }) => ({ path, digest })),
      stdoutDigest: result.stdoutDigest, exitCode: result.exitCode
    };
    assert.deepEqual(checkedAction, actionResult);
    assert.deepEqual(metadata.map(file => readFileSync(file)), originalMetadata);
    await Promise.all([router, ...owners].map(stop));

    const segmentAllocatedBytesDelta = afterCompact.segment.allocatedBytes - before.segment.allocatedBytes;
    const indexAllocatedBytesDelta = afterCompact.index.allocatedBytes - before.index.allocatedBytes;
    return {
      strategy, limits: config, reclamation, controls: { empty, scanOnly },
      space: {
        before, afterApply, afterTrim, afterCompact,
        indexedChunkBytesRemoved: initialInventories[0].totals.indexedBytes - afterApplyInventory.totals.indexedBytes,
        segmentLengthBytesRecovered: before.segment.lengthBytes - afterCompact.segment.lengthBytes,
        segmentAllocatedBytesDelta, indexAllocatedBytesDelta,
        sourceAllocatedBytesDelta: segmentAllocatedBytesDelta + indexAllocatedBytesDelta,
        trim: { elapsedMs: trim.elapsedMs, reclaimedBytes: trimmedBytes },
        compact: { elapsedMs: compact.elapsedMs, reclaimedBytes: compactedBytes, movedBytes: compactedBytes }
      },
      verified: { initialInventories, afterApplyInventory, finalInventories, action: checkedAction }
    };
  } finally {
    try {
      await Promise.all([...stops].map(stop => stop()));
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  }
}

for (let pair = 1; pair <= Number(pairs); pair++) {
  const order = pair % 2 === 1 ? ['onePage', 'batch'] : ['batch', 'onePage'];
  const trials = [];
  for (const strategy of order) trials.push(await trial(strategy));
  assert.deepEqual(trials[0].verified, trials[1].verified);
  const onePage = trials.find(result => result.strategy === 'onePage');
  const batch = trials.find(result => result.strategy === 'batch');
  assert.equal(onePage.controls.scanOnly.scanned, batch.controls.scanOnly.scanned);
  assert.equal(onePage.controls.scanOnly.inventoryPages, batch.controls.scanOnly.inventoryPages);
  assert.equal(onePage.reclamation.logicalBytesRemoved, batch.reclamation.logicalBytesRemoved);
  assert.equal(onePage.space.indexedChunkBytesRemoved, batch.space.indexedChunkBytesRemoved);
  assert.equal(onePage.space.segmentLengthBytesRecovered, batch.space.segmentLengthBytesRecovered);
  const comparison = {
    fewerApplyCommands: onePage.reclamation.commands.length - batch.reclamation.commands.length,
    fewerSourceAudits: onePage.reclamation.sourceAudits - batch.reclamation.sourceAudits,
    lessModeledSourceAuditLogicalBytes:
      onePage.reclamation.modeledSourceAuditLogicalBytes - batch.reclamation.modeledSourceAuditLogicalBytes,
    childWallMsSaved: onePage.reclamation.childWallMs - batch.reclamation.childWallMs,
    scanOnlyChildWallMsSaved: onePage.controls.scanOnly.childWallMs - batch.controls.scanOnly.childWallMs,
    additionalSourceAllocatedBytes: batch.space.sourceAllocatedBytesDelta - onePage.space.sourceAllocatedBytesDelta
  };
  console.log(JSON.stringify({ workloadVersion, profile, pair, environment, workload, trials, comparison }));
}
