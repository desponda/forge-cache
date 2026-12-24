import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { get } from 'node:http';
import { tmpdir } from 'node:os';
import { basename, join, resolve } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { blob } from './lib/native-store.mjs';

const [executable, seedArgument = '192', ...extra] = process.argv.slice(2);
const seedCount = Number(seedArgument);
assert.ok(executable && !extra.length && /^\d+$/.test(seedArgument) && seedCount >= 64 && seedCount <= 384,
  'Usage: node scripts/native-reconcile-load.mjs FORGE_SERVICE [SEED_KEYS (64–384)]');
const binary = resolve(executable);
const defs = loader.loadSync('build/bazel/remote/execution/v2/remote_execution.proto', {
  includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String
});
const { ContentAddressableStorage } = grpc.loadPackageDefinition(defs).build.bazel.remote.execution.v2;
const { OK } = grpc.status;
const OWNERS = [0, 1, 2];
const ALL_COPIES = 0b111;
const MASKS = [1, 2, 4, 3, 5, 6, ALL_COPIES];
const SIZES = [4096, 16384, 65536];
const LATE_PER_SIDE = 4;
const PAGE_ROWS = 32;
const BASELINE_MS = 750;
const READ_DELAY_MS = 4;
const MAX_READS_PER_LANE = 8000;
const RUN_MS = 60000;
const CHILD_MS = 10000;
const WIRE_BATCH = 8;

const root = mkdtempSync(join(tmpdir(), 'forge-reconcile-load-'));
const actionDir = join(root, 'actions');
const started = performance.now();
const now = () => performance.now() - started;
const remaining = () => Math.max(0, RUN_MS - now());
const controller = new AbortController();
const { signal } = controller;
const timer = setTimeout(() => controller.abort(Error('Run exceeded its time budget')), RUN_MS);
const interrupt = name => controller.abort(Error('Interrupted by ' + name));
process.once('SIGINT', interrupt);
process.once('SIGTERM', interrupt);
const env = { PATH: process.env.PATH, FORGE_MAX_BYTES: '16777216', FORGE_MAX_OBJECTS: '1024' };
const children = new Map();
const clients = new Set();
function kill(child) {
  if (child.pid && child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
}
function closeClients() {
  for (const client of clients) client.close();
  clients.clear();
}
function killChildren() {
  for (const child of children.keys()) kill(child);
}
signal.addEventListener('abort', () => { closeClients(); killChildren(); }, { once: true });
process.once('exit', killChildren);

async function parallel(promises) {
  const results = await Promise.allSettled(promises);
  for (const result of results) if (result.status === 'rejected') throw result.reason;
  return results.map(result => result.value);
}

async function bounded(work, timeout, message) {
  let alarm;
  try {
    return await Promise.race([work, new Promise((_, reject) => {
      alarm = setTimeout(() => reject(Error(message)), Math.max(1, timeout));
    })]);
  } finally {
    clearTimeout(alarm);
  }
}

function launch(args, options) {
  signal.throwIfAborted();
  const child = spawn(binary, args, { cwd: root, env: options, stdio: ['ignore', 'pipe', 'pipe'] });
  let stdout = '';
  let stderr = '';
  let overflow = false;
  let spawnError;
  let lineReady;
  const line = new Promise(resolve => { lineReady = resolve; });
  child.on('error', error => { spawnError = error; });
  child.stdout.on('data', bytes => {
    if (overflow) return;
    if (stdout.length + bytes.length > 4096) {
      overflow = true;
      kill(child);
      return;
    }
    stdout += bytes.toString('utf8');
    const newline = stdout.indexOf('\n');
    if (newline >= 0) lineReady(stdout.slice(0, newline));
  });
  child.stderr.on('data', bytes => { stderr = (stderr + bytes.toString('utf8')).slice(-2048); });
  const closed = new Promise(resolve => child.once('close', (code, reason) => {
    children.delete(child);
    resolve({ code, reason, stdout, stderr, spawnError, overflow });
  }));
  children.set(child, closed);
  return { line, closed };
}

function childError(result, label) {
  return result.spawnError ?? Error(label + ' exited (' + (result.reason ?? result.code) + ')'
    + (result.overflow ? ' with oversized stdout' : '') + (result.stderr ? '\n' + result.stderr.trim() : ''));
}

async function serve(name, peers) {
  const dir = join(root, name);
  mkdirSync(dir, { mode: 0o700 });
  const server = peers
    ? launch(['cluster', dir, '0', peers.join(',')], env)
    : launch([dir, '0'], { ...env, FORGE_PREFILL_SOURCE: '1', FORGE_INVENTORY_PORT: '0' });
  const address = await bounded(Promise.race([server.line, server.closed.then(result => {
    signal.throwIfAborted();
    throw childError(result, name);
  })]), Math.min(CHILD_MS, remaining()), name + ' did not announce a listening address');
  const match = /^127\.0\.0\.1:([1-9]\d{0,4})(?: inventory=(127\.0\.0\.1:[1-9]\d{0,4}))?$/.exec(address.trim());
  assert.ok(match && Boolean(match[2]) !== Boolean(peers), 'unexpected listener announcement');
  return { port: match[1], inventory: match[2], rpc: openCas(match[1]) };
}

function openCas(port) {
  const client = new ContentAddressableStorage('127.0.0.1:' + port, grpc.credentials.createInsecure(), {
    'grpc.enable_http_proxy': 0, 'grpc.enable_retries': 0, 'grpc.use_local_subchannel_pool': 1,
    'grpc.max_receive_message_length': 1 << 20, 'grpc.max_send_message_length': 1 << 20
  });
  clients.add(client);
  const write = promisify(client.batchUpdateBlobs.bind(client));
  const read = promisify(client.batchReadBlobs.bind(client));
  return (method, request) => {
    signal.throwIfAborted();
    return (method === 'read' ? read : write)({ digestFunction: 1, ...request },
      { deadline: Date.now() + Math.min(5000, remaining()) });
  };
}

function item(label, index, size = SIZES[index % SIZES.length]) {
  return blob(createHash('shake256', { outputLength: size })
    .update(`forge-reconcile-load-v1/${label}/${index}`).digest());
}

const ledger = new Map();
const sorted = () => [...ledger.values()].sort((a, b) => Buffer.compare(a.key, b.key));
const bytes = items => items.reduce((sum, entry) => sum + entry.data.length, 0);
const hasCopy = (entry, owner) => Boolean(entry.mask & (1 << owner));
const missingCopies = entry => OWNERS.filter(owner => !hasCopy(entry, owner)).length;
const copyDebt = items => items.reduce((sum, entry) => sum + missingCopies(entry), 0);
function row(entry, mask) {
  return { ...entry, mask, key: Buffer.from(entry.digest.hash, 'hex') };
}

async function put(owners, rows) {
  assert.equal(new Set(rows.map(entry => entry.digest.hash)).size, rows.length, 'duplicate fixture digest');
  for (const entry of rows) assert.ok(!ledger.has(entry.digest.hash), 'repeated fixture digest');
  for (const owner of OWNERS) {
    const copies = rows.filter(entry => hasCopy(entry, owner));
    for (let offset = 0; offset < copies.length; offset += WIRE_BATCH) {
      const batch = copies.slice(offset, offset + WIRE_BATCH);
      const requests = batch.map(({ digest, data }) => ({ digest, data }));
      const { responses } = await owners[owner].rpc('write', { requests });
      assert.deepEqual(responses.map(reply => reply.digest), requests.map(entry => entry.digest));
      assert.ok(responses.every(reply => (reply.status?.code ?? OK) === OK), 'fixture seed write failed');
    }
  }
  for (const entry of rows) ledger.set(entry.digest.hash, entry);
}

function readCodes(reply, expected) {
  assert.deepEqual(reply.responses?.map(entry => entry.digest), expected.map(entry => entry.digest));
  return reply.responses.map((entry, index) => {
    const code = entry.status?.code ?? OK;
    assert.equal(entry.compressor ?? 0, 0);
    if (code === OK) assert.deepEqual(entry.data, expected[index].data, 'incorrect successful read bytes');
    else assert.equal(entry.data?.length ?? 0, 0, 'failed read returned data');
    return code;
  });
}

async function inventoryPage(address, cursor) {
  const query = cursor ? '?cursor=' + encodeURIComponent(cursor) : '';
  const response = await new Promise((resolve, reject) => {
    get('http://' + address + '/api/inventory' + query, {
      agent: false, signal: AbortSignal.any([signal, AbortSignal.timeout(3000)])
    }, resolve).once('error', reject);
  });
  let size = 0;
  const chunks = [];
  try {
    assert.equal(response.statusCode, 200);
    for await (const chunk of response) {
      size += chunk.length;
      assert.ok(size <= 65536, 'oversized owner inventory response');
      chunks.push(chunk);
    }
    return JSON.parse(Buffer.concat(chunks).toString('utf8'));
  } finally {
    response.destroy();
  }
}

async function inventory(owners) {
  return parallel(owners.map(async ({ inventory: address }, owner) => {
    const expected = sorted().filter(entry => hasCopy(entry, owner));
    const seen = new Map();
    const cursors = new Set();
    let snapshot;
    let cursor;
    do {
      assert.ok(cursors.size <= Math.ceil(expected.length / PAGE_ROWS), 'too many inventory pages');
      const page = await inventoryPage(address, cursor);
      snapshot ??= page.snapshot;
      assert.ok(typeof snapshot === 'string' && snapshot === page.snapshot, 'inventory snapshot changed');
      assert.equal(page.totals.objects, expected.length);
      assert.ok(Array.isArray(page.items) && page.items.length <= PAGE_ROWS, 'oversized owner inventory page');
      for (const entry of page.items) {
        assert.equal(entry.kind, 'cas');
        assert.ok(!seen.has(entry.hash), 'duplicate inventory digest');
        seen.set(entry.hash, entry.sizeBytes);
      }
      cursor = page.nextCursor;
      if (cursor) {
        assert.ok(typeof cursor === 'string' && cursor.length <= 128 && !cursors.has(cursor));
        cursors.add(cursor);
      }
    } while (cursor);
    assert.deepEqual(seen, new Map(expected.map(entry => [entry.digest.hash, entry.data.length])));
    return seen.size;
  }));
}

async function finalBytes(owners) {
  const expected = sorted();
  return parallel(owners.map(async owner => {
    for (let offset = 0; offset < expected.length; offset += WIRE_BATCH) {
      const batch = expected.slice(offset, offset + WIRE_BATCH);
      const reply = await owner.rpc('read', { digests: batch.map(entry => entry.digest) });
      assert.ok(readCodes(reply, batch).every(code => code === OK), 'converged owner is missing content');
    }
    return expected.length;
  }));
}

function chooseInserts(boundary) {
  const sides = { behind: [], ahead: [] };
  for (let candidate = 0; candidate < 256; candidate++) {
    const entry = row(item('late', candidate), MASKS[candidate % (MASKS.length - 1)]);
    const order = Buffer.compare(entry.key, boundary);
    assert.notEqual(order, 0, 'late digest equals existing key');
    const selected = order < 0 ? sides.behind : sides.ahead;
    if (selected.length < LATE_PER_SIDE) selected.push(entry);
    if (sides.behind.length === LATE_PER_SIDE && sides.ahead.length === LATE_PER_SIDE) return sides;
  }
  throw Error('could not select both sides of the first page boundary');
}

const report = {
  workload: 'forge-reconcile-load-v1', binary: basename(binary),
  platform: process.platform, arch: process.arch, node: process.version,
  config: { seedCount, pageRows: PAGE_ROWS, sizes: SIZES, latePerSide: LATE_PER_SIDE,
    baselineMs: BASELINE_MS, readDelayMs: READ_DELAY_MS, runMs: RUN_MS },
  inventories: {}, passes: [], readers: []
};

async function sweepPage(pass, cursor, boundary) {
  // The global first 32 entries must appear in the first 128 rows of any
  // owner containing them. Sorting the full fixture ledger avoids modeling
  // the service's inventory merge or reading its cursor format.
  const remainingKeys = sorted().filter(entry => !boundary || Buffer.compare(entry.key, boundary) > 0);
  const page = remainingKeys.slice(0, PAGE_ROWS);
  assert.ok(page.length, 'unexpected empty page');
  const repaired = copyDebt(page);
  const restoredBytes = page.reduce((sum, entry) => sum + missingCopies(entry) * entry.data.length, 0);
  const issuedMs = now();
  const child = launch(['reconcile', actionDir, '1', '0', String(PAGE_ROWS), cursor], env);
  const result = await bounded(child.closed, Math.min(CHILD_MS, remaining()), 'reconcile page timed out');
  const endedMs = now();
  signal.throwIfAborted();
  if (result.code !== 0 || result.overflow) throw childError(result, 'reconcile');
  const match = /^scanned=(\d+) verified=(\d+) repaired=(\d+) logical_bytes=(\d+) next_cursor=(\S{1,200})\s*$/.exec(result.stdout);
  assert.ok(match, 'malformed reconcile counters');
  const [, scanned, verified, copies, logicalBytes, next] = match;
  const actual = [scanned, verified, copies, logicalBytes].map(Number);
  const done = next === 'done';
  pass.pages.push({
    issuedMs, endedMs, scanned: actual[0], verified: actual[1], repaired: actual[2], logicalBytes: actual[3],
    restoredBytes, done, first: page[0].digest.hash, last: page.at(-1).digest.hash
  });
  assert.deepEqual(actual, [page.length, page.length, repaired, bytes(page)]);
  assert.equal(done, remainingKeys.length === page.length, 'incorrect sweep terminal cursor');
  for (const entry of page) entry.mask = ALL_COPIES;
  return { next, boundary: page.at(-1).key };
}

async function sweep(name, afterFirst) {
  const pass = { name, startedMs: now(), pages: [] };
  report.passes.push(pass);
  const seen = new Set();
  let cursor = 'start';
  let boundary;
  do {
    assert.ok(!seen.has(cursor) && seen.size < 16, 'reconcile cursor repeated or pass exceeded 16 pages');
    seen.add(cursor);
    ({ next: cursor, boundary } = await sweepPage(pass, cursor, boundary));
    if (afterFirst && seen.size === 1) await afterFirst(boundary);
  } while (cursor !== 'done');
  pass.endedMs = now();
  return pass;
}

let offering = true;
const readers = [];
async function startReader(port, target, lane) {
  const rpc = openCas(port);
  const samples = [];
  report.readers.push({ lane, samples });
  async function read() {
    const reply = await rpc('read', { digests: [target.digest] });
    return { code: readCodes(reply, [target])[0], scope: 'item' };
  }
  assert.equal((await read()).code, OK, 'foreground warmup failed');
  readers.push((async () => {
    while (offering) {
      signal.throwIfAborted();
      assert.ok(samples.length < MAX_READS_PER_LANE, 'foreground sample limit exceeded');
      const issuedMs = now();
      let outcome;
      try {
        outcome = await read();
      } catch (error) {
        signal.throwIfAborted();
        if (!Number.isInteger(error.code) || error.code <= OK) throw error;
        outcome = { code: error.code, scope: 'rpc' };
      }
      samples.push({ issuedMs, endedMs: now(), ...outcome });
      if (offering) await sleep(READ_DELAY_MS, undefined, { signal });
    }
  })().catch(error => controller.abort(error)));
}

function summarize(windows) {
  const durationMs = windows.reduce((sum, window) => sum + window.endedMs - window.issuedMs, 0);
  const reads = report.readers.map(({ lane, samples }) => {
    const inside = samples.filter(sample => windows.some(window =>
      sample.issuedMs >= window.issuedMs && sample.endedMs <= window.endedMs));
    const errors = {};
    for (const sample of inside) {
      if (sample.code === OK) continue;
      const key = sample.scope + '_' + sample.code;
      errors[key] = (errors[key] ?? 0) + 1;
    }
    const succeeded = inside.filter(sample => sample.code === OK).length;
    return { lane, attempted: inside.length, succeeded, errors,
      successfulReadsPerSecond: durationMs > 0 ? succeeded * 1000 / durationMs : null,
      latencyMs: latency(inside) };
  });
  return { durationMs, reads };
}

function latency(windows) {
  const times = windows.map(window => window.endedMs - window.issuedMs).sort((a, b) => a - b);
  const rank = p => times[Math.ceil(p * times.length) - 1] ?? null;
  return { p50: rank(0.5), p95: rank(0.95), p99: rank(0.99), max: times.at(-1) ?? null };
}

function summarizePass(pass) {
  const foreground = summarize(pass.pages);
  const counters = Object.fromEntries(['scanned', 'verified', 'repaired', 'logicalBytes', 'restoredBytes']
    .map(key => [key, pass.pages.reduce((sum, page) => sum + page[key], 0)]));
  const rate = count => foreground.durationMs > 0 ? count * 1000 / foreground.durationMs : null;
  return { ...counters, ...foreground, pageLatencyMs: latency(pass.pages), verifiedBytesPerSecond: rate(counters.logicalBytes),
    repairedCopiesPerSecond: rate(counters.repaired), restoredBytesPerSecond: rate(counters.restoredBytes) };
}

try {
  const owners = [];
  for (const index of OWNERS) owners.push(await serve('owner-' + index));
  const router = await serve('actions', owners.map(owner => owner.port));
  const hot = [0, 1].map(index => row(item('hot', index, 16384), ALL_COPIES));
  const seed = Array.from({ length: seedCount }, (_, index) => row(item('seed', index), MASKS[index % MASKS.length]));
  await put(owners, [...seed, ...hot]);
  report.seedMissingCopies = copyDebt(seed);
  report.inventories.seed = await inventory(owners);

  for (const [index, target] of hot.entries()) await startReader(router.port, target, index);
  report.baseline = { issuedMs: now() };
  await sleep(BASELINE_MS, undefined, { signal });
  report.baseline.endedMs = now();

  let inserts;
  const first = await sweep('first', async boundary => {
    report.inventories.firstPage = await inventory(owners);
    inserts = chooseInserts(boundary);
    report.inserts = {
      boundary: boundary.toString('hex'),
      behind: inserts.behind.map(entry => entry.digest.hash), ahead: inserts.ahead.map(entry => entry.digest.hash),
      behindMissingCopies: copyDebt(inserts.behind), aheadMissingCopies: copyDebt(inserts.ahead)
    };
    await put(owners, [...inserts.behind, ...inserts.ahead]);
  });
  assert.ok(seed.every(entry => !missingCopies(entry)) && inserts.ahead.every(entry => !missingCopies(entry)));
  assert.equal(copyDebt(inserts.behind), report.inserts.behindMissingCopies);
  report.inventories.firstPass = await inventory(owners);
  report.firstPassMissingCopies = copyDebt(sorted());
  const firstCounts = summarizePass(first);
  assert.equal(firstCounts.repaired, report.seedMissingCopies + report.inserts.aheadMissingCopies);

  const second = await sweep('second');
  assert.equal(copyDebt(sorted()), 0, 'second pass left missing copies in the reference ledger');
  assert.equal(summarizePass(second).repaired, report.inserts.behindMissingCopies);
  offering = false;
  await Promise.all(readers);
  signal.throwIfAborted();
  for (const measurement of [summarize([report.baseline]), summarizePass(first), summarizePass(second)]) {
    assert.ok(measurement.reads.every(lane => lane.succeeded > 0), 'foreground reader made no timed progress');
  }
  for (const reader of report.readers) {
    assert.ok(reader.samples.every(sample => sample.code === OK), 'foreground request failed');
  }
  report.inventories.secondPass = await inventory(owners);
  report.verifiedCopies = await finalBytes(owners);
} catch (error) {
  report.error = error.message;
  throw error;
} finally {
  clearTimeout(timer);
  offering = false;
  closeClients();
  killChildren();
  try {
    await parallel([...children.values()].map(closed => bounded(closed, 3000, 'child did not terminate after SIGKILL')));
    await Promise.all(readers);
    rmSync(root, { recursive: true, force: true });
  } catch (error) {
    report.cleanupError = error.message;
    for (const child of children.keys()) {
      child.stdout.destroy();
      child.stderr.destroy();
      child.unref();
    }
    throw error;
  } finally {
    if (!children.size) process.removeListener('exit', killChildren);
    process.removeListener('SIGINT', interrupt);
    process.removeListener('SIGTERM', interrupt);
    if (Number.isFinite(report.baseline?.endedMs)) report.baseline.stats = summarize([report.baseline]);
    for (const pass of report.passes) pass.stats = summarizePass(pass);
    report.totalMs = now();
    console.log(JSON.stringify(report));
  }
}
