import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { mkdirSync, mkdtempSync, rmSync, statSync } from 'node:fs';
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

assert.equal(process.argv.length, 3, 'Usage: node scripts/native-prefill-impact.mjs BINARY');
const binary = resolve(process.argv[2]);
const defs = loader.loadSync('build/bazel/remote/execution/v2/remote_execution.proto', {
  includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true
});
const { ContentAddressableStorage } = grpc.loadPackageDefinition(defs).build.bazel.remote.execution.v2;
const { OK, NOT_FOUND } = grpc.status;
const now = process.hrtime.bigint;
const runCommand = promisify(execFile);
const env = { PATH: process.env.PATH };
const objectBytes = 64 << 10;
const perClass = 128;
const lateCount = 8;
const budget = 224;
const rate = 2;
const lanes = 4;
const windowMs = 2000;
const maxAttemptsPerLane = 32768;

// Independent reference for the two equal source groups and new weight two.
// Fully sort the placement v1 ranks per parity and move the upper half.
function rank(id) {
  const u64 = value => BigInt.asUintN(64, value);
  let z = (3n << 32n) + BigInt(id) + 0x9e3779b97f4a7c15n;
  z = u64((z ^ (z >> 30n)) * 0xbf58476d1ce4e5b9n);
  z = u64((z ^ (z >> 27n)) * 0x94d049bb133111ebn);
  return z ^ (z >> 31n);
}
const moving = new Set([0, 1].flatMap(group =>
  Array.from({ length: 32768 }, (_, i) => ({ id: i * 2 + group, rank: rank(i * 2 + group) }))
    .sort((a, b) => a.rank < b.rank ? -1 : 1).slice(16384).map(({ id }) => id)));
const bucket = item => Buffer.from(item.digest.hash.slice(0, 4), 'hex').readUInt16LE();
const group = item => bucket(item) % 2;
const moves = item => moving.has(bucket(item));
const classes = Array.from({ length: 4 }, () => []);
const late = [];
for (let i = 0; i < 4096 && (classes.some(items => items.length < perClass) || late.length < lateCount); i++) {
  const item = blob(createHash('shake256', { outputLength: objectBytes })
    .update(`forge-prefill-impact-v1/${i}`).digest());
  const category = classes[2 * group(item) + Number(moves(item))];
  if (category.length < perClass) category.push(item);
  else if (group(item) === 0 && moves(item) && late.length < lateCount) late.push(item);
}
assert.deepEqual(classes.map(items => items.length), Array(4).fill(perClass));
assert.equal(late.length, lateCount);
const seed = classes.flat();
const all = [...seed, ...late];
assert.equal(new Set(all.map(item => item.digest.hash)).size, all.length);
assert.equal(late.filter(item => group(item) === 0 && moves(item)).length, lateCount);

const root = mkdtempSync(join(tmpdir(), 'forge-prefill-impact-'));
const active = new Set();
const servers = [];
function kill(child) {
  if (child.pid && child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
}
process.on('exit', () => { for (const child of active) kill(child); });
for (const event of ['SIGINT', 'SIGTERM']) process.once(event, () => process.exit(1));

function directory(name) {
  const dir = join(root, name);
  mkdirSync(dir, { mode: 0o700 });
  return dir;
}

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
  servers.push(stop);
  const lines = createInterface({ input: child.stdout });
  try {
    const [address] = await Promise.race([
      once(lines, 'line', { signal: AbortSignal.timeout(10000) }),
      closed.then(() => { throw Error(`Server exited before listening in ${dir}`); })
    ]);
    assert.match(address, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
    cas = new ContentAddressableStorage(address, grpc.credentials.createInsecure(), {
      'grpc.enable_retries': 0, 'grpc.enable_http_proxy': 0
    });
    return { cas, port: address.split(':')[1], stop };
  } finally {
    lines.close();
    child.stdout.resume();
  }
}

function rpc(cas, method) {
  const call = promisify(cas[method].bind(cas));
  return (request, timeout = 10000) => call({ digestFunction: 1, ...request }, { deadline: Date.now() + timeout });
}

function checkRead({ responses }, items) {
  assert.equal(responses.length, items.length);
  return responses.map((response, i) => {
    const item = items[i];
    const code = response.status?.code ?? OK;
    assert.deepEqual(response.digest, item.digest);
    assert.equal(response.compressor, 0);
    assert.ok(code === OK ? response.data.equals(item.data) : response.data.length === 0, item.digest.hash);
    return code;
  });
}

async function upload(server, items) {
  const write = rpc(server.cas, 'batchUpdateBlobs');
  for (let i = 0; i < items.length; i += 8) {
    const requests = items.slice(i, i + 8);
    const { responses } = await write({ requests });
    assert.deepEqual(responses.map(response => response.digest), requests.map(item => item.digest));
    assert.ok(responses.every(response => (response.status?.code ?? OK) === OK));
  }
}

async function audit(server, items, present = () => true) {
  const read = rpc(server.cas, 'batchReadBlobs');
  for (let i = 0; i < items.length; i += 8) {
    const batch = items.slice(i, i + 8);
    assert.deepEqual(checkRead(await read({ digests: batch.map(item => item.digest) }), batch),
      batch.map(item => present(item) ? OK : NOT_FOUND));
  }
}

async function foreground(read, evidence = () => null) {
  const before = evidence();
  const began = now();
  let ended;
  const boundary = sleep(windowMs).then(() => {
    ended = now();
    return evidence();
  });
  // The timer and all in-flight reads are drained before switching phases.
  const workers = Array.from({ length: lanes }, async (_, lane) => {
    const keys = seed.filter(item => group(item) === lane % 2);
    const samples = [], errorsByCode = {};
    let attempts = 0, lateSuccesses = 0, lateErrors = 0;
    while (ended === undefined) {
      assert.ok(attempts < maxAttemptsPerLane, 'foreground attempt cap reached');
      const item = keys[(attempts++ + Math.floor(lane / 2) * 127) % keys.length];
      const start = now();
      let reply, errorKey;
      try {
        reply = await read({ digests: [item.digest] }, 1000);
      } catch (error) {
        assert.ok(Number.isInteger(error.code) && error.code > 0 && error.code <= 16, error);
        errorKey = `rpc_${error.code}`;
      }
      if (reply) {
        const [code] = checkRead(reply, [item]);
        if (code !== OK) errorKey = `item_${code}`;
      }
      const finish = now();
      if (ended !== undefined && finish >= ended) {
        if (errorKey) lateErrors++;
        else lateSuccesses++;
      } else if (errorKey) {
        errorsByCode[errorKey] = (errorsByCode[errorKey] ?? 0) + 1;
      } else {
        samples.push(Number(finish - start));
      }
    }
    assert.equal(attempts, samples.length + Object.values(errorsByCode).reduce((a, b) => a + b, 0) +
      lateSuccesses + lateErrors);
    return { attempts, samples, errorsByCode, lateSuccesses, lateErrors };
  });
  const [edge, ...results] = await Promise.allSettled([boundary, ...workers]);
  for (const result of [edge, ...results]) if (result.status === 'rejected') throw result.reason;
  const values = results.map(result => result.value);
  const samples = values.flatMap(lane => lane.samples);
  const elapsedNs = Number(ended - began);
  const errorsByCode = {};
  for (const lane of values) {
    for (const [code, count] of Object.entries(lane.errorsByCode)) {
      errorsByCode[code] = (errorsByCode[code] ?? 0) + count;
    }
  }
  return {
    elapsedNs, successes: samples.length, errors: Object.values(errorsByCode).reduce((a, b) => a + b, 0),
    errorsByCode, successesPerSecond: samples.length * 1e9 / elapsedNs, latency: distribution(samples),
    lateErrors: values.reduce((sum, lane) => sum + lane.lateErrors, 0),
    insufficientLatencySamples: samples.length < 100,
    byLane: values.map(lane => ({ attempts: lane.attempts, successes: lane.samples.length,
      lateSuccesses: lane.lateSuccesses, lateErrors: lane.lateErrors })),
    segmentLengthAtStart: before, segmentLengthAtEnd: edge.value
  };
}

try {
  const action = directory('actions');
  const sources = Array.from({ length: 6 }, (_, i) => directory(`source-${i}`));
  const targets = Array.from({ length: 3 }, (_, i) => directory(`target-${i}`));
  const owners = [];
  for (const dir of sources) owners.push(await start(dir, [dir, '0'], { ...env, FORGE_PREFILL_SOURCE: '1' }));
  const ports = owners.map(owner => owner.port);
  const groups = [ports.slice(0, 3).join(','), ports.slice(3).join(',')];
  const router = await start(action, ['cluster', action, '0', ...groups]);
  await upload(router, seed);
  await audit(router, seed);

  // Choose new ports while the existing listeners are still bound.
  const scratch = [];
  for (let i = 0; i < targets.length; i++) {
    const dir = directory(`scratch-${i}`);
    scratch.push(await start(dir, [dir, '0']));
  }
  await Promise.all(scratch.map(server => server.stop()));
  const added = scratch.map(server => server.port);
  const triple = added.join(',');
  function transfer(op, args) {
    const started = now();
    const command = runCommand(binary, [op, action, '2', triple, ...args, ...targets], {
      cwd: root, env: { ...env, FORGE_PREFILL_MIB_PER_SECOND: String(rate) },
      timeout: 45000, killSignal: 'SIGKILL', maxBuffer: 16384
    });
    active.add(command.child);
    const result = command.then(({ stdout }) => ({ stdout: stdout.trim(), elapsedNs: Number(now() - started) }))
      .finally(() => active.delete(command.child));
    return { child: command.child, result };
  }
  function checkPrefill(result, count, exhausted) {
    const match = /^copied=(\d+) logical_bytes=(\d+) budget_exhausted=(true|false) pages=(\d+)$/.exec(result.stdout);
    assert.ok(match, result.stdout);
    assert.deepEqual(match.slice(1, 4), [String(count), String(count * objectBytes), String(exhausted)]);
    return { objects: count, logicalBytes: count * objectBytes, pages: Number(match[4]), elapsedNs: result.elapsedNs };
  }

  const read = rpc(router.cas, 'batchReadBlobs');
  const baseline = await foreground(read);
  const first = transfer('prefill', [String(budget)]);
  // The command can fail while the foreground sampler is still draining.
  const drained = first.result.then(() => null, error => error);
  const segment = join(targets[0], 'payload.v1.seg');
  function copying() {
    assert.ok(first.child.pid && first.child.exitCode === null && first.child.signalCode === null &&
      active.has(first.child), 'prefill exited before the measured window ended');
    return statSync(segment, { throwIfNoEntry: false })?.size ?? 0;
  }
  let during;
  try {
    const startWait = now();
    while (copying() === 0) {
      assert.ok(now() - startWait < 15000000000n, 'prefill made no observable copy progress');
      await sleep(25);
    }
    during = await foreground(read, copying);
    assert.ok(during.segmentLengthAtStart > 0 && during.segmentLengthAtEnd > during.segmentLengthAtStart,
      'foreground window did not bracket destination growth');
  } catch (error) {
    // Preserve the command's exit status and stderr if it failed before
    // the measurement. A cleanup kill must not mask the original failure.
    const earlyExit = first.child.exitCode !== null || first.child.signalCode !== null;
    if (!earlyExit) kill(first.child);
    const failure = await drained;
    if (earlyExit && failure) throw new AggregateError([error, failure], 'prefill failed during measurement');
    throw error;
  }
  const firstPass = checkPrefill(await first.result, budget, true);

  // All moving group-zero seed entries fit before this checkpoint. Late
  // group-zero writes are invisible to the resumed pass in group one.
  await upload(router, late);
  await audit(router, late);
  const resumed = checkPrefill(await transfer('prefill', ['4096']).result, 2 * perClass - budget, false);
  await router.stop();
  await Promise.all(owners.map(owner => owner.stop()));
  const finish = await transfer('finish-growth', sources).result;
  const moved = all.filter(moves).length;
  assert.equal(finish.stdout, `generation=2 scanned_entries=${all.length * 3} moved_objects=${moved} ` +
    `logical_bytes=${moved * objectBytes} copies=3 caught_up=${lateCount}`);

  for (const [i, dir] of sources.entries()) await start(dir, [dir, ports[i]]);
  const newOwners = [];
  for (const [i, dir] of targets.entries()) newOwners.push(await start(dir, [dir, added[i]]));
  const expanded = await start(action, ['cluster', action, router.port, ...groups, triple]);
  await audit(expanded, all);
  for (const owner of newOwners) await audit(owner, all, moves);
  console.log(JSON.stringify({ workload: 'native-prefill-impact-v1', weights: [1, 1, 2],
    lanes, windowMs, objectBytes, seededObjects: seed.length, prefillMiBPerSecond: rate,
    baseline, during, firstPass, resumed, reconciliation: { elapsedNs: finish.elapsedNs,
      caughtUpObjects: lateCount, caughtUpLogicalBytes: lateCount * objectBytes, movedObjects: moved,
      movedLogicalBytes: moved * objectBytes }, verifiedPayloads: all.length }));
} finally {
  const stopped = await Promise.allSettled(servers.map(stop => stop()));
  rmSync(root, { recursive: true, force: true });
  for (const result of stopped) if (result.status === 'rejected') throw result.reason;
}
