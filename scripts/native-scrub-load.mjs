import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { blob } from './lib/native-store.mjs';
import { distribution } from './lib/pressure-validation.mjs';

const [executable, order = 'serial-first', ...extra] = process.argv.slice(2);
assert.ok(executable && !extra.length && ['serial-first', 'parallel-first'].includes(order),
  'Usage: node scripts/native-scrub-load.mjs BINARY [serial-first|parallel-first]');
const binary = resolve(executable);
const modes = order === 'serial-first' ? ['serial', 'parallel'] : ['parallel', 'serial'];
const definitions = loader.loadSync('build/bazel/remote/execution/v2/remote_execution.proto', {
  includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true
});
const { ContentAddressableStorage } = grpc.loadPackageDefinition(definitions).build.bazel.remote.execution.v2;
const { OK, NOT_FOUND } = grpc.status;
const now = process.hrtime.bigint;
const exec = promisify(execFile);
const seedCount = 256, objectBytes = 65536, throughputPageRows = 32;
const partialCount = 48, partialBytes = 1024, faultPageRows = 128;
const lanes = 4, thinkMs = 2, maxSamplesPerLane = 8000;
const ownerIndexes = [0, 1, 2];
const masks = [1, 2, 4, 3, 5, 6];
const env = { PATH: process.env.PATH, FORGE_MAX_BYTES: String(32 << 20),
  FORGE_MAX_OBJECTS: '1024', FORGE_MAX_PARTS: '8192' };

function object(cohort, index, size, mask) {
  const label = `forge-scrub-load-v1/${cohort}/${index}`;
  const request = blob(createHash('shake256', { outputLength: size }).update(label).digest());
  return { request, hash: request.digest.hash, size, mask };
}
const seed = Array.from({ length: seedCount }, (_, index) => object('replicated', index, objectBytes, 7));
const partial = Array.from({ length: partialCount }, (_, index) =>
  object('partial', index, partialBytes, masks[index % masks.length]));
const sorted = items => items.slice().sort((a, b) => a.hash < b.hash ? -1 : 1);
const ledger = sorted([...seed, ...partial]);
assert.equal(new Set(ledger.map(item => item.hash)).size, ledger.length);
const unvisited = ledger.slice(faultPageRows);
assert.ok(unvisited.some(item => item.mask === 2) && unvisited.some(item => item.mask === 4));

const root = mkdtempSync(join(tmpdir(), 'forge-scrub-load-'));
const action = join(root, 'actions');
const active = new Map();
const controller = new AbortController();
const { signal } = controller;
const timer = setTimeout(() => controller.abort(Error('scrub load exceeded 90 seconds')), 90000);
const interrupt = name => controller.abort(Error(`scrub load interrupted by ${name}`));
process.once('SIGINT', interrupt);
process.once('SIGTERM', interrupt);
function kill(child) {
  if (child.pid && child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
}
function killAll() { for (const child of active.keys()) kill(child); }
signal.addEventListener('abort', killAll, { once: true });
process.once('exit', killAll);

async function start(dir, port = '0', triple) {
  signal.throwIfAborted();
  const child = spawn(binary, triple ? ['cluster', dir, port, triple] : [dir, port], {
    cwd: root, env: triple ? env : { ...env, FORGE_PREFILL_SOURCE: '1' }, stdio: ['ignore', 'pipe', 'inherit']
  });
  const closed = once(child, 'close');
  let cas;
  async function stop() {
    cas?.close();
    kill(child);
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
    return { dir, port: Number(address.split(':')[1]), stop, call: (method, body, timeout = 10000) => {
      signal.throwIfAborted();
      return promisify(cas[method].bind(cas))({ digestFunction: 1, ...body }, { deadline: Date.now() + timeout });
    } };
  } finally {
    lines.close();
    child.stdout.resume();
  }
}

async function load(owner, items) {
  for (let offset = 0; offset < items.length; offset += 8) {
    const requests = items.slice(offset, offset + 8).map(item => item.request);
    const { responses } = await owner.call('batchUpdateBlobs', { requests });
    assert.deepEqual(responses.map(reply => reply.digest), requests.map(item => item.digest));
    assert.ok(responses.every(reply => (reply.status?.code ?? OK) === OK));
  }
}

function verifyRead({ responses }, items) {
  assert.deepEqual(responses.map(reply => reply.digest), items.map(item => item.request.digest));
  return responses.map((reply, i) => {
    const code = reply.status?.code ?? OK;
    assert.equal(reply.compressor, 0);
    assert.ok(code === OK ? reply.data.equals(items[i].request.data) : reply.data.length === 0, items[i].hash);
    return code;
  });
}

async function scrub(mode, limit, cursor) {
  signal.throwIfAborted();
  const begin = now();
  const child = exec(binary, ['scrub', action, '1', '0', String(limit), cursor], {
    cwd: root, env: { ...env, FORGE_SCRUB_PARALLEL: mode === 'parallel' ? '1' : '0' },
    timeout: 15000, killSignal: 'SIGKILL', maxBuffer: 262144
  });
  active.set(child.child, async () => { kill(child.child); await child.catch(() => {}); });
  try {
    const { stdout, stderr } = await child;
    const end = now();
    assert.equal(stderr, '');
    return { begin, end, report: JSON.parse(stdout) };
  } finally {
    active.delete(child.child);
  }
}

function expectedPage(report, entries, ports, done) {
  const replicas = ports.map((port, i) => {
    const verified = entries.filter(item => item.mask & (1 << i)).length;
    return { port, verified, missing: entries.length - verified, corrupt: 0 };
  });
  const findings = entries.filter(item => item.mask !== 7).map(item => ({
    hash: item.hash, size: item.size, missing_ports: ports.filter((_, i) => !(item.mask & (1 << i))), corrupt_ports: []
  }));
  const logicalBytes = entries.reduce((total, item) => total + item.size, 0);
  assert.deepEqual(report, { version: 1, generation: '1', group: 0, scanned: entries.length, checked: entries.length,
    historical: 0, logical_bytes: logicalBytes, replicas, findings, next_cursor: report.next_cursor });
  if (done) assert.equal(report.next_cursor, 'done');
  else {
    assert.match(report.next_cursor, /^[0-9a-f]{64}:[0-9a-f]{64}$/);
    assert.equal(report.next_cursor.split(':')[1], entries.at(-1).hash);
  }
}

async function walk(mode, entries, ports, limit, cursor = 'start', offset = 0) {
  const pages = [];
  while (offset < entries.length) {
    const page = await scrub(mode, limit, cursor);
    const end = Math.min(offset + limit, entries.length);
    expectedPage(page.report, entries.slice(offset, end), ports, end === entries.length);
    cursor = page.report.next_cursor;
    pages.push(page);
    offset = end;
  }
  return pages;
}

async function withReaders(router, work) {
  const records = Array.from({ length: lanes }, () => []);
  const body = item => ({ digests: [item.request.digest] });
  await Promise.all(records.map(async (_, lane) => {
    const item = seed[lane * 17];
    assert.deepEqual(verifyRead(await router.call('batchReadBlobs', body(item), 1000), [item]), [OK]);
  }));
  let finish = false;
  const workers = records.map(async (samples, lane) => {
    for (let i = 0; !finish; i++) {
      signal.throwIfAborted();
      assert.ok(i < maxSamplesPerLane, 'foreground attempt cap reached');
      const item = seed[(lane * 17 + i) % seed.length];
      const begin = now();
      let reply, errorKey;
      try {
        reply = await router.call('batchReadBlobs', body(item), 1000);
      } catch (error) {
        assert.ok(Number.isInteger(error.code) && error.code > 0 && error.code <= 16, error);
        errorKey = `rpc_${error.code}`;
      }
      if (reply) {
        const [code] = verifyRead(reply, [item]);
        if (code !== OK) errorKey = `item_${code}`;
      }
      samples.push({ begin, end: now(), errorKey });
      if (!finish) await sleep(thinkMs, undefined, { signal });
    }
  });
  const drained = Promise.allSettled(workers);
  let result;
  try { result = await work(); } finally {
    finish = true;
    for (const worker of await drained) if (worker.status === 'rejected') throw worker.reason;
  }
  return { result, records };
}

function summarize(records, begin, end) {
  const errorsByCode = {}, samples = [];
  const perLane = records.map(lane => {
    let successes = 0, errors = 0, crossing = 0;
    for (const attempt of lane) {
      if (attempt.end < begin || attempt.begin >= end) continue;
      if (attempt.begin < begin || attempt.end > end) crossing++;
      else if (attempt.errorKey) {
        errorsByCode[attempt.errorKey] = (errorsByCode[attempt.errorKey] ?? 0) + 1;
        errors++;
      } else {
        successes++;
        samples.push(Number(attempt.end - attempt.begin));
      }
    }
    return { successes, errors, crossing };
  });
  const elapsedNs = Number(end - begin);
  return { elapsedNs, successes: samples.length, errors: perLane.reduce((n, lane) => n + lane.errors, 0),
    errorsByCode, successesPerSecond: samples.length * 1e9 / elapsedNs, latency: distribution(samples),
    insufficientLatencySamples: samples.length < 100, perLane };
}

function capture(owners) {
  const paths = owners.flatMap(owner => ['payload.v1.seg', 'index.v1.redb'].map(file => join(owner.dir, file)));
  paths.push(...['payload.v1.seg', 'index.v1.redb', 'placement.v1', 'members.v1'].map(file => join(action, file)));
  return {
    names: [...owners.map(owner => owner.dir), action].map(dir => readdirSync(dir).sort()),
    digests: paths.map(path => [path, createHash('sha256').update(readFileSync(path)).digest('hex')]),
  };
}

async function measure(mode, router, ports) {
  const active = await withReaders(router, () => walk(mode, sorted(seed), ports, throughputPageRows));
  const pages = active.result;
  const begin = pages[1].begin, end = pages.at(-1).end;
  const elapsed = end - begin;
  assert.ok(elapsed > 0n && elapsed <= 15000000000n, 'active comparison window exceeded 15 seconds');
  const foreground = summarize(active.records, begin, end);
  const innerPages = pages.slice(1);
  const commandOverlapByLane = active.records.map(records => records.filter(attempt => !attempt.errorKey &&
    innerPages.some(page => page.begin <= attempt.begin && attempt.end <= page.end)).length);
  assert.ok(commandOverlapByLane.every(count => count > 0), 'an active lane made no verified progress inside a scrub command');

  const control = await withReaders(router, async () => {
    const begin = now();
    await sleep(Math.ceil(Number(elapsed) / 1e6) + 2, undefined, { signal });
    return begin;
  });
  const baseline = summarize(control.records, control.result, control.result + elapsed);
  const wallNs = Number(end - pages[0].begin);
  const logicalBytes = seedCount * objectBytes;
  return { baseline, foreground: { ...foreground, commandOverlapByLane },
    scrub: { wallNs, pageNs: pages.map(page => Number(page.end - page.begin)),
    checked: seedCount, logicalBytes, verifiedCopyLogicalBytes: 3 * logicalBytes,
    objectsPerSecond: seedCount * 1e9 / wallNs, logicalBytesPerSecond: logicalBytes * 1e9 / wallNs,
    verifiedCopyLogicalBytesPerSecond: 3 * logicalBytes * 1e9 / wallNs } };
}

async function faults(router, owners, ports) {
  for (const i of ownerIndexes) await load(owners[i], partial.filter(item => item.mask & (1 << i)));
  const before = capture(owners);
  const head = (await scrub('serial', faultPageRows, 'start')).report;
  expectedPage(head, ledger.slice(0, faultPageRows), ports, false);
  assert.deepEqual((await scrub('parallel', faultPageRows, 'start')).report, head);
  assert.deepEqual(capture(owners), before);
  const cursor = head.next_cursor;
  const originalDirs = owners.map(owner => owner.dir);
  const unavailable = error => error.code === 1 && error.stdout === '' &&
    /scrub inventory RPC (failed|timed out) for group 0/.test(error.stderr);

  await Promise.all([owners[1].stop(), owners[2].stop()]);
  const survivor = capture([owners[0]]);
  await assert.rejects(scrub('parallel', faultPageRows, cursor), unavailable);
  assert.deepEqual(verifyRead(await router.call('batchReadBlobs', { digests: [seed[0].request.digest] }), [seed[0]]), [OK]);
  assert.deepEqual(capture([owners[0]]), survivor);
  owners[1] = await start(originalDirs[1], String(ports[1]));
  const twoLive = capture(owners.slice(0, 2));
  await assert.rejects(scrub('parallel', faultPageRows, cursor), unavailable);
  assert.deepEqual(capture(owners.slice(0, 2)), twoLive);
  owners[2] = await start(originalDirs[2], String(ports[2]));

  const recovered = capture(owners);
  const resumed = await walk('parallel', ledger, ports, faultPageRows, cursor, faultPageRows);
  assert.deepEqual(capture(owners), recovered);
  for (const i of ownerIndexes) {
    for (let offset = 0; offset < partial.length; offset += 16) {
      const items = partial.slice(offset, offset + 16);
      const reply = await owners[i].call('batchReadBlobs', { digests: items.map(item => item.request.digest) });
      assert.deepEqual(verifyRead(reply, items), items.map(item => item.mask & (1 << i) ? OK : NOT_FOUND));
    }
  }
  const partialCopies = partial.reduce((n, item) => n + ownerIndexes.filter(i => item.mask & (1 << i)).length, 0);
  const missingCopies = [head, ...resumed.map(page => page.report)].flatMap(page => page.replicas)
    .reduce((n, replica) => n + replica.missing, 0);
  assert.equal(missingCopies, partial.length * 3 - partialCopies);
  return { partialDigests: partial.length, partialCopies, missingCopies, simultaneousStoppedOwners: 2,
    failedResumes: 2, beforeLossRows: head.scanned, resumedPageRows: resumed.map(page => page.report.scanned),
    unchangedFiles: true };
}

try {
  mkdirSync(action, { mode: 0o700 });
  const owners = [];
  for (const i of ownerIndexes) {
    const dir = join(root, `owner-${i}`);
    mkdirSync(dir, { mode: 0o700 });
    owners.push(await start(dir));
  }
  const ports = owners.map(owner => owner.port);
  const router = await start(action, '0', ports.join(','));
  await load(router, seed);
  const before = capture(owners);
  const paired = {};
  for (const mode of modes) paired[mode] = await measure(mode, router, ports);
  assert.deepEqual(capture(owners), before);
  const fault = await faults(router, owners, ports);
  console.log(JSON.stringify({ workload: 'native-scrub-load-v2', seedCount, objectBytes, throughputPageRows,
    faultPageRows, lanes, thinkMs, order: modes, withinModeOrder: ['scrub', 'baseline'], cases: paired, fault }));
} finally {
  clearTimeout(timer);
  const stopped = await Promise.allSettled([...active.values()].map(stop => stop()));
  rmSync(root, { recursive: true, force: true });
  for (const result of stopped) if (result.status === 'rejected') throw result.reason;
}
