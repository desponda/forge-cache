// Paired single-owner frontend RAM workloads.
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { createReadStream } from 'node:fs';
import { mkdtemp, readFile, rm, statfs } from 'node:fs/promises';
import { cpus, release, tmpdir, totalmem } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { blob } from './lib/native-store.mjs';
import { ramCounters } from './lib/ram-metrics.mjs';

const [, , executable, ...options] = process.argv;
const mixed = options.at(-1) === '--mixed-v2';
const shared = options.at(-1) === '--shared-v3';
if (mixed || shared) options.pop();
const [pairsArg = '1'] = options;
assert.ok(executable && options.length <= 1 && /^[1-8]$/.test(pairsArg),
  'Usage: node scripts/native-ram-load.mjs PATH_TO_BINARY [PAIRS=1..8] [--mixed-v2|--shared-v3]');
assert.ok(['linux', 'darwin'].includes(process.platform), 'RSS sampling requires Linux or macOS');
const binary = resolve(executable);
const pairs = Number(pairsArg);
const seed = 42;
const lanes = 4;
const waves = 32;
const objectBytes = 256 << 10;
const enabledBytes = lanes * objectBytes;
const ownerBytes = 64 << 20;
const sampleIntervalMs = process.platform === 'linux' ? 25 : 100;
const callTimeoutMs = 5000;
const statusName = code => grpc.status[code] ?? 'OTHER';
const rssSource = process.platform === 'linux' ? 'procfs VmRSS' : 'ps rss';
const runFile = promisify(execFile);
const proto = loader.loadSync([
  'build/bazel/remote/execution/v2/remote_execution.proto', 'google/bytestream/bytestream.proto'
], { includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true });
const services = grpc.loadPackageDefinition(proto);
const { ContentAddressableStorage } = services.build.bazel.remote.execution.v2;
const { ByteStream } = services.google.bytestream;
const credentials = grpc.credentials.createInsecure();

function makeCorpus() {
  let state = seed;
  return Array.from({ length: lanes * (waves + 1) }, () => {
    const data = Buffer.alloc(objectBytes);
    for (let offset = 0; offset < data.length; offset += 4) {
      state ^= state << 13;
      state ^= state >>> 17;
      state ^= state << 5;
      data.writeUInt32LE(state >>> 0, offset);
    }
    const item = blob(data);
    return { ...item, resourceName: 'blobs/' + item.digest.hash + '/' + item.digest.sizeBytes };
  });
}

const hot = Array.from({ length: lanes }, (_, lane) => lane);
const bursts = keys => Array.from({ length: waves }, (_, wave) => hot.map(lane => keys(wave, lane)));
const serialHot = hot.map(key => [key]);
const coldBursts = bursts((wave, lane) => lanes * (wave + 1) + lane);
const phases = [
  { name: 'hot-repeated', bursts: bursts(wave => wave % lanes), ownerCallsEnabled: 0 },
  { name: 'hot-distinct', bursts: bursts((wave, lane) => (wave + lane) % lanes), ownerCallsEnabled: 0 },
  { name: 'cold-distinct', bursts: coldBursts, ownerCallsEnabled: waves * lanes },
  { name: 'post-pollution', bursts: serialHot, ownerCallsEnabled: lanes }
];

// Clear the first-hit residents with two full cold bursts before interleaving.
// Between repeats of one hot key, three whole mixed bursts complete.
// Their nine new cold keys exceed the four-object resident budget.
const coldPrelude = 2;
const mixedWaves = (waves - coldPrelude) * lanes / (lanes - 1);
const mixedBursts = Array.from({ length: mixedWaves }, (_, wave) => {
  let cold = (coldPrelude + 1) * lanes + wave * (lanes - 1);
  const hotLane = (wave + Math.floor(wave / lanes)) % lanes;
  return hot.map(lane => lane === hotLane ? wave % lanes : cold++);
});
const lastHot = (mixedWaves - 1) % lanes;
const mixedPhases = [
  { name: 'hot-warmup', bursts: [...serialHot, ...serialHot], firstHit: lanes, secondHit: 2 * lanes },
  { name: 'cold-prelude', bursts: coldBursts.slice(0, coldPrelude),
    firstHit: coldPrelude * lanes, secondHit: coldPrelude * lanes },
  { name: 'mixed-scan', bursts: mixedBursts, firstHit: mixedWaves * lanes, secondHit: mixedWaves * (lanes - 1) },
  // The final hot key is still resident under first-hit. Probe it before adding the other hot keys.
  { name: 'post-scan', bursts: [[lastHot], ...serialHot.filter(([key]) => key !== lastHot)],
    firstHit: lanes - 1, secondHit: 0 }
];
const sharedWaves = 64;
const sharedFirst = waves;
const distinctFirst = sharedFirst + sharedWaves;
const sharedPhases = [
  { name: 'single-cold', bursts: Array.from({ length: sharedFirst }, (_, key) => [key]) },
  { name: 'duplicate-cold', bursts: Array.from({ length: sharedWaves }, (_, wave) =>
    hot.map(() => sharedFirst + wave)) },
  { name: 'distinct-cold', bursts: Array.from({ length: (lanes * (waves + 1) - distinctFirst) / lanes }, (_, wave) =>
    hot.map(lane => distinctFirst + wave * lanes + lane)) }
];
const corpus = makeCorpus();
assert.equal(new Set(corpus.map(item => item.digest.hash)).size, corpus.length);
const digests = corpus.map(item => item.digest);
const workload = shared ? 'native-ram-load-shared-v3' : mixed ? 'native-ram-load-mixed-v2' : 'native-ram-load-v1';
const workloadSettings = shared ? {
  capacityBytes: enabledBytes, admission: 'second-hit', phases: sharedPhases, digests
} : mixed ? { capacityBytes: enabledBytes, phases: mixedPhases, digests } : { warmup: serialHot, phases, digests };
const workloadHash = createHash('sha256').update(JSON.stringify(workloadSettings)).digest('hex');

async function binaryHash() {
  const hash = createHash('sha256');
  for await (const data of createReadStream(binary)) hash.update(data);
  return hash.digest('hex');
}

const children = new Set();
function killChildren() {
  for (const child of children) child.kill('SIGKILL');
}
process.on('exit', killChildren);
for (const [signal, code] of [['SIGINT', 130], ['SIGTERM', 143]]) {
  process.once(signal, () => process.exit(code));
}

async function withServer(dir, args, settings, work) {
  const child = spawn(binary, args, {
    cwd: dir, env: { PATH: process.env.PATH, ...settings }, stdio: ['ignore', 'pipe', 'inherit']
  });
  children.add(child);
  const closed = new Promise(resolve => child.once('close', (code, signal) => {
    children.delete(child);
    resolve({ code, signal });
  }));
  const lines = createInterface({ input: child.stdout });
  const clients = [];
  let completed = false;
  try {
    const [line] = await Promise.race([
      once(lines, 'line', { signal: AbortSignal.timeout(10000) }),
      once(child, 'exit').then(([code, signal]) => assert.fail('service exited at startup (' + (signal ?? code) + ')'))
    ]);
    const [address, diagnostic] = line.split(' ');
    const loopback = /^127\.0\.0\.1:([1-9]\d{0,4})$/;
    const port = address.match(loopback)?.[1];
    assert.ok(port && Number(port) <= 65535);
    const label = settings.FORGE_INVENTORY_PORT ? 'inventory='
      : settings.FORGE_FRONTEND_METRICS_PORT ? 'metrics=' : undefined;
    let endpoint;
    if (label) {
      assert.ok(diagnostic?.startsWith(label), 'required diagnostic listener missing');
      endpoint = diagnostic.slice(label.length);
      assert.ok(loopback.test(endpoint));
    } else {
      assert.equal(diagnostic, undefined);
    }
    assert.equal(line, label ? address + ' ' + label + endpoint : address);
    function connect(Service) {
      const client = new Service(address, credentials, { 'grpc.enable_retries': 0 });
      clients.push(client);
      return client;
    }
    const result = await work({ pid: child.pid, port, inventory: endpoint, connect });
    completed = true;
    return result;
  } finally {
    for (const client of clients) client.close();
    lines.close();
    if (children.has(child)) child.kill('SIGTERM');
    const timer = setTimeout(() => child.kill('SIGKILL'), 3000);
    try {
      const { code, signal } = await closed;
      if (completed) assert.ok(code === 0 || signal === 'SIGTERM', 'service did not shut down cleanly');
    } finally {
      clearTimeout(timer);
    }
  }
}

async function seedOwner(owner) {
  const cas = owner.connect(ContentAddressableStorage);
  const put = promisify(cas.batchUpdateBlobs.bind(cas));
  for (let i = 0; i < corpus.length; i += 8) {
    const requests = corpus.slice(i, i + 8).map(({ digest, data }) => ({ digest, data }));
    const { responses } = await put({ requests }, { deadline: Date.now() + callTimeoutMs });
    assert.equal(responses.length, requests.length);
    for (const [index, response] of responses.entries()) {
      assert.equal(response.status?.code ?? grpc.status.OK, grpc.status.OK);
      assert.deepEqual(response.digest, requests[index].digest);
    }
  }
}

async function counters(owner) {
  const response = await fetch('http://' + owner.inventory + '/metrics', { signal: AbortSignal.timeout(callTimeoutMs) });
  assert.equal(response.status, 200);
  const values = Object.fromEntries([...(await response.text()).matchAll(
    /^forge_cache_bytestream_reads_total\{role="(origin|joined)"\} (\d+)$/gm
  )].map(match => [match[1], Number(match[2])]));
  for (const role of ['origin', 'joined']) assert.ok(Number.isSafeInteger(values[role]));
  return values;
}

function counterDelta(before, after) {
  const origin = after.origin - before.origin;
  const joined = after.joined - before.joined;
  assert.ok(origin >= 0 && joined >= 0, 'owner counters reset');
  return { origin, joined, total: origin + joined };
}

async function readBlob(client, key) {
  const item = corpus[key];
  const start = performance.now();
  const call = client.read({ resourceName: item.resourceName }, { deadline: Date.now() + callTimeoutMs });
  let offset = 0;
  try {
    for await (const { data } of call) {
      if (data.length === 0 || data.length > 65536 ||
          !data.equals(item.data.subarray(offset, offset + data.length))) {
        call.cancel();
        return { error: 'integrity', elapsedMs: performance.now() - start };
      }
      offset += data.length;
    }
    return { error: offset === item.data.length ? null : 'integrity', elapsedMs: performance.now() - start };
  } catch (error) {
    return { error: 'rpc-' + statusName(error.code), elapsedMs: performance.now() - start };
  }
}

async function rss(owner, front) {
  let ownerKiB, frontendKiB;
  if (process.platform === 'linux') {
    const rssField = /^VmRSS:\s+(\d+) kB$/m;
    [ownerKiB, frontendKiB] = await Promise.all([procMemory(owner.pid, rssField), procMemory(front.pid, rssField)]);
  } else {
    const { stdout } = await runFile('/bin/ps', ['-o', 'pid=', '-o', 'rss=', '-p', owner.pid + ',' + front.pid],
      { timeout: callTimeoutMs });
    const samples = new Map(stdout.trim().split('\n').map(line => line.trim().split(/\s+/).map(Number)));
    ownerKiB = samples.get(owner.pid);
    frontendKiB = samples.get(front.pid);
  }
  assert.ok([ownerKiB, frontendKiB].every(value => Number.isSafeInteger(value) && value > 0), 'missing process RSS');
  return { owner: ownerKiB, frontend: frontendKiB, client: Math.ceil(process.memoryUsage.rss() / 1024) };
}

async function procMemory(pid, field) {
  const status = await readFile('/proc/' + pid + '/status', 'utf8');
  return Number(status.match(field)?.[1]);
}

async function highWater(owner, front) {
  if (process.platform !== 'linux') return null;
  const field = /^VmHWM:\s+(\d+) kB$/m;
  const [ownerKiB, frontendKiB, clientKiB] = await Promise.all([
    procMemory(owner.pid, field), procMemory(front.pid, field), procMemory(process.pid, field)
  ]);
  assert.ok([ownerKiB, frontendKiB, clientKiB].every(value => Number.isSafeInteger(value) && value > 0));
  return { owner: ownerKiB, frontend: frontendKiB, client: clientKiB };
}

async function sampleRss(owner, front, work) {
  const before = await rss(owner, front);
  const peak = { ...before };
  let samples = 1;
  const record = data => {
    samples++;
    for (const role of Object.keys(peak)) peak[role] = Math.max(peak[role], data[role]);
  };
  let pending, sampleError;
  const timer = setInterval(() => {
    if (pending || sampleError) return;
    pending = rss(owner, front).then(record, error => { sampleError = error; }).finally(() => { pending = null; });
  }, sampleIntervalMs);
  let result;
  try {
    result = await work();
  } finally {
    clearInterval(timer);
    await pending;
  }
  if (sampleError) throw sampleError;
  const after = await rss(owner, front);
  record(after);
  return { ...result, rssKiB: { before, peak, after, samples } };
}

function summarize(outcomes, elapsedMs) {
  const latencies = outcomes.map(outcome => outcome.elapsedMs).sort((a, b) => a - b);
  const quantile = q => latencies[Math.ceil(q * latencies.length) - 1];
  const failures = {};
  let verified = 0;
  for (const { error } of outcomes) {
    if (error) failures[error] = (failures[error] ?? 0) + 1;
    else verified++;
  }
  return {
    attempted: outcomes.length, verified, failed: outcomes.length - verified, failures, elapsedMs,
    verifiedReadsPerSecond: verified * 1000 / elapsedMs,
    verifiedMiBPerSecond: verified * objectBytes * 1000 / elapsedMs / (1 << 20),
    latencyMs: { samples: latencies.length, p50: quantile(0.5), p95: quantile(0.95), p99: quantile(0.99) }
  };
}

async function measure(owner, front, clients, phase, expected, { allowJoins = false, splitTraffic = false } = {}) {
  const before = await counters(owner);
  const keys = phase.bursts.flat();
  const result = await sampleRss(owner, front, async () => {
    const outcomes = [];
    const started = performance.now();
    for (const burst of phase.bursts) {
      const replies = await Promise.all(burst.map((key, lane) => readBlob(clients[lane], key)));
      outcomes.push(...replies);
      if (replies.some(reply => reply.error)) break;
    }
    const elapsedMs = performance.now() - started;
    const summary = summarize(outcomes, elapsedMs);
    if (splitTraffic) {
      const hotOutcomes = [];
      const coldOutcomes = [];
      outcomes.forEach((outcome, i) => (keys[i] < lanes ? hotOutcomes : coldOutcomes).push(outcome));
      summary.traffic = {};
      if (hotOutcomes.length) summary.traffic.hot = summarize(hotOutcomes, elapsedMs);
      if (coldOutcomes.length) summary.traffic.cold = summarize(coldOutcomes, elapsedMs);
    }
    return summary;
  });
  const ownerReads = counterDelta(before, await counters(owner));
  const planned = keys.length;
  const validJoins = allowJoins || ownerReads.joined === 0;
  const inRange = Array.isArray(expected)
    ? ownerReads.total >= expected[0] && ownerReads.total <= expected[1] : ownerReads.total === expected;
  return { phase: phase.name, planned, ...result, ownerReads, expectedOwnerReads: expected,
    passed: result.verified === planned && inRange && validJoins };
}

async function trial(root, capacity, admission, coalescing) {
  const dir = await mkdtemp(join(root, 'store-'));
  try {
    return await withServer(dir, [dir, '0'], {
      FORGE_INVENTORY_PORT: '0', FORGE_MAX_BYTES: String(ownerBytes)
    }, async owner => {
      await seedOwner(owner);
      return withServer(dir, ['frontend', owner.port, '0'], {
        FORGE_FRONTEND_RAM_BYTES: String(capacity), FORGE_SHARE_READS: '0',
        FORGE_FRONTEND_RAM_ADMISSION: admission,
        FORGE_FRONTEND_RAM_COALESCE: coalescing === undefined ? undefined : coalescing ? '1' : '0',
        FORGE_FRONTEND_METRICS_PORT: coalescing === undefined ? undefined : '0'
      }, async front => {
        const clients = hot.map(() => front.connect(ByteStream));
        await Promise.all(clients.map(client => promisify(client.waitForReady.bind(client))(Date.now() + callTimeoutMs)));
        if (coalescing !== undefined) return sharedTrial(owner, front, clients, capacity, coalescing);
        if (admission) return mixedTrial(owner, front, clients, capacity, admission);
        for (const [lane, key] of hot.entries()) {
          const result = await readBlob(clients[lane], key);
          assert.equal(result.error, null, 'warmup read failed');
        }
        const warmupOwnerReads = counterDelta({ origin: 0, joined: 0 }, await counters(owner));
        assert.deepEqual(warmupOwnerReads, { origin: lanes, joined: 0, total: lanes }, 'warmup must start cold');
        const results = [];
        for (const phase of phases) {
          const expected = capacity ? phase.ownerCallsEnabled : phase.bursts.flat().length;
          const result = await measure(owner, front, clients, phase, expected, {
            allowJoins: capacity === 0 && phase.name === 'hot-repeated'
          });
          results.push(result);
          if (!result.passed) break;
        }
        return { capacityBytes: capacity, warmupOwnerReads, phases: results, passed: results.every(result => result.passed) };
      });
    });
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}

async function sharedTrial(owner, front, clients, capacity, coalescing) {
  const results = [];
  for (const phase of sharedPhases) {
    const duplicate = phase.name === 'duplicate-cold';
    const expected = duplicate ? (coalescing ? [sharedWaves, sharedWaves * 2] : [sharedWaves * 2, sharedWaves * lanes])
      : phase.bursts.flat().length;
    const before = await ramCounters(front.inventory);
    const result = await measure(owner, front, clients, phase, expected, { allowJoins: duplicate && !coalescing });
    const after = await ramCounters(front.inventory);
    const frontend = Object.fromEntries(Object.keys(before).map(key => [key, after[key] - before[key]]));
    assert.ok(Object.values(frontend).every(value => value >= 0), 'frontend counter reset');
    const passed = result.passed &&
      frontend.hits + frontend.misses === result.planned &&
      frontend.verified_fills === result.ownerReads.total && frontend.failures === 0 &&
      frontend.misses >= frontend.verified_fills + frontend.coalesced_joins &&
      (duplicate && coalescing ? frontend.coalesced_joins > 0 : frontend.coalesced_joins === 0) &&
      (duplicate || frontend.hits === 0);
    results.push({ ...result, frontend, highWaterKiB: await highWater(owner, front), passed });
    if (!passed) break;
  }
  return { admission: 'second-hit', coalescing, capacityBytes: capacity, phases: results,
    passed: results.every(result => result.passed) };
}

async function mixedTrial(owner, front, clients, capacity, admission) {
  const results = [];
  for (const phase of mixedPhases) {
    const expected = admission === 'first-hit' ? phase.firstHit : phase.secondHit;
    const result = await measure(owner, front, clients, phase, expected, { splitTraffic: true });
    results.push(result);
    if (!result.passed) break;
  }
  return { admission, capacityBytes: capacity, phases: results, passed: results.every(result => result.passed) };
}

function mixedDeltas(trials) {
  const first = trials.find(trial => trial.admission === 'first-hit');
  const second = trials.find(trial => trial.admission === 'second-hit');
  return second.phases.map((after, i) => {
    const before = first.phases[i];
    return {
      phase: after.phase,
      ownerReads: after.ownerReads.total - before.ownerReads.total,
      verifiedMiBPerSecond: after.verifiedMiBPerSecond - before.verifiedMiBPerSecond,
      p99Ms: after.latencyMs.p99 - before.latencyMs.p99,
      frontendPeakKiB: after.rssKiB.peak.frontend - before.rssKiB.peak.frontend
    };
  });
}

const sha256 = await binaryHash();
const root = await mkdtemp(join(tmpdir(), 'forge-ram-load-'));
try {
  const machine = {
    os: process.platform, release: release(), arch: process.arch, cpu: cpus()[0]?.model ?? null,
    logicalCpus: cpus().length, memoryBytes: totalmem(), fsType: (await statfs(root)).type
  };
  for (let pair = 1; pair <= pairs; pair++) {
    const order = shared ? [false, true] : mixed ? ['first-hit', 'second-hit'] : [0, enabledBytes];
    if (pair % 2 === 0) order.reverse();
    const trials = [];
    for (const mode of order) {
      trials.push(await (shared ? trial(root, enabledBytes, 'second-hit', mode)
        : mixed ? trial(root, enabledBytes, mode) : trial(root, mode)));
    }
    const passed = trials.every(trial => trial.passed);
    console.log(JSON.stringify({
      workload,
      pair, workloadHash, binarySha256: sha256, seed, objectBytes, lanes,
      waves: shared ? sharedWaves : mixed ? mixedWaves : waves,
      ownerBytes, node: process.version, machine, rssSource, sampleIntervalMs, trials, passed,
      ...(mixed && passed ? { secondHitMinusFirstHit: mixedDeltas(trials) } : {})
    }));
    if (!passed) {
      process.exitCode = 1;
      break;
    }
  }
} finally {
  await rm(root, { recursive: true, force: true });
}
