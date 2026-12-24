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

const [, , path, pairs = '1', profile] = process.argv;
assert.ok(path && /^[1-4]$/.test(pairs) && (profile === undefined || profile === 'small') && process.argv.length <= 5,
  'Usage: node scripts/native-reclaim-load.mjs BINARY [PAIRS=1..4] [small]');
const binary = resolve(path);
const small = profile === 'small';
const workloadVersion = small ? 'native-reclaim-small-cost-v1' : 'native-reclaim-cost-v1';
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

function checkPage({ lines }, mode, port, keys, scanned, boundary) {
  const summary = fields(lines.at(-1));
  assert.deepEqual(lines.slice(0, -1), keys.map(hash => `digest=${hash} size=${objectBytes}`));
  assert.deepEqual(summary, {
    mode, generation: '2', source_port: port, scanned: String(scanned),
    victims: String(keys.length), logical_bytes: String(keys.length * objectBytes),
    next_cursor: summary.next_cursor
  });
  if (boundary === undefined) {
    assert.equal(summary.next_cursor, 'done');
  } else {
    assert.match(summary.next_cursor, /^[a-f0-9]{64}:[a-f0-9]{64}$/);
    assert.equal(summary.next_cursor.slice(65), boundary);
  }
  return summary.next_cursor;
}

async function apply(root, actionDir, paths, port, budget) {
  const expectedKeys = byHash(seed);
  const expectedMoved = byHash(moved);
  const removed = [];
  const pages = [];
  let cursor = 'start';
  let nextRow = 0;
  const reclaim = (mode, after, limit = budget) => run(root, [
    'reclaim', mode, actionDir, '2', port, String(limit), after, ...paths
  ]);
  let scope;
  if (small) {
    const first = expectedKeys.indexOf(expectedMoved[0]);
    const probe = await reclaim('preview', 'start', 1);
    scope = checkPage(probe, 'preview', port, [expectedMoved[0]], first + 1, expectedMoved[0]).slice(0, 64);
  }
  const began = performance.now();
  for (let i = 0; i <= seed.length; i++) {
    const keys = [];
    const firstRow = nextRow;
    while (nextRow < expectedKeys.length && nextRow - firstRow < 128 && keys.length < budget) {
      const key = expectedKeys[nextRow++];
      if (movingKeys.has(key)) keys.push(key);
    }
    const scanned = nextRow - firstRow;
    const boundary = nextRow < expectedKeys.length ? expectedKeys[nextRow - 1] : undefined;
    let controls;
    let previewCursor;
    if (small && keys.length) {
      // A victim page can prefetch more rows than it visits. Match each
      // count separately with a suffix of retained keys on the same store.
      const fetchedRows = Math.min(128, expectedKeys.length - firstRow);
      assert.ok(expectedKeys.slice(-fetchedRows).every(key => !movingKeys.has(key)));
      const control = async (count) => {
        const after = count ? expectedKeys.at(-count - 1) : 'f'.repeat(64);
        const result = await reclaim('apply', scope + ':' + after);
        checkPage(result, 'apply', port, [], count, undefined);
        return result.elapsedMs;
      };
      const emptyFirst = i % 2 === 0;
      let emptyMs;
      let scanMs;
      let fetchMs;
      if (emptyFirst) {
        emptyMs = await control(0);
        scanMs = await control(scanned);
        fetchMs = scanned === fetchedRows ? scanMs : await control(fetchedRows);
      } else {
        fetchMs = await control(fetchedRows);
        scanMs = scanned === fetchedRows ? fetchMs : await control(scanned);
        emptyMs = await control(0);
      }
      const preview = await reclaim('preview', cursor);
      previewCursor = checkPage(preview, 'preview', port, keys, scanned, boundary);
      controls = { emptyMs, scanMs, fetchMs, fetchedRows, previewMs: preview.elapsedMs, emptyFirst };
    }
    const result = await reclaim('apply', cursor);
    const nextCursor = checkPage(result, 'apply', port, keys, scanned, boundary);
    if (previewCursor !== undefined) assert.equal(nextCursor, previewCursor);
    if (nextCursor !== 'done' && (scope || cursor !== 'start')) {
      assert.equal(nextCursor.slice(0, 64), scope ?? cursor.slice(0, 64));
    }
    pages.push({
      elapsedMs: result.elapsedMs, scanned, victims: keys.length,
      auditedSourceObjects: keys.length ? seed.length - removed.length : 0,
      ...(controls ? { controls } : {})
    });
    removed.push(...keys);
    cursor = nextCursor;
    if (cursor === 'done') break;
  }
  const wallMs = performance.now() - began;
  assert.equal(cursor, 'done');
  assert.deepEqual(removed, expectedMoved);
  return {
    wallMs, childWallMs: pages.reduce((sum, page) => sum + page.elapsedMs, 0), pages,
    sourceAudits: pages.filter(page => page.victims > 0).length,
    modeledSourceAuditLogicalBytes: objectBytes * pages.reduce((sum, page) => sum + page.auditedSourceObjects, 0),
    logicalBytesRemoved: removed.length * objectBytes
  };
}

async function trial(budget) {
  const root = mkdtempSync(join(tmpdir(), 'forge-reclaim-cost-'));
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
    const before = sourceFiles(source);
    const reclamation = await apply(root, actionDir, paths, ports[0], budget);
    const afterApply = sourceFiles(source);
    const noVictim = await run(root, ['reclaim', 'apply', actionDir, '2', ports[0], String(budget), 'start', ...paths]);
    const noVictimRows = Math.min(128, kept.length);
    const noVictimBoundary = noVictimRows < kept.length ? byHash(kept)[noVictimRows - 1] : undefined;
    checkPage(noVictim, 'apply', ports[0], [], noVictimRows, noVictimBoundary);
    assert.deepEqual(readFileSync(segment), originalSegment);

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
      budget, reclamation, noVictimControlMs: noVictim.elapsedMs,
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
  const order = pair % 2 === 1 ? [1, 8] : [8, 1];
  const trials = [];
  for (const budget of order) trials.push(await trial(budget));
  assert.deepEqual(trials[0].verified, trials[1].verified);
  const [one, eight] = trials.toSorted((a, b) => a.budget - b.budget);
  const comparison = {
    excessSourceAuditsAtOne: one.reclamation.sourceAudits - eight.reclamation.sourceAudits,
    excessModeledSourceAuditLogicalBytesAtOne:
      one.reclamation.modeledSourceAuditLogicalBytes - eight.reclamation.modeledSourceAuditLogicalBytes,
    excessChildWallMsAtOne: one.reclamation.childWallMs - eight.reclamation.childWallMs
  };
  console.log(JSON.stringify({ workloadVersion, pair, environment, workload, trials, comparison }));
}
