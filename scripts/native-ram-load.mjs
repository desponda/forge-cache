// Paired single-owner frontend RAM workload, version 1.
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

const [, , executable, pairsArg = '1'] = process.argv;
assert.ok(executable && process.argv.length <= 4 && /^[1-8]$/.test(pairsArg),
  'Usage: node scripts/native-ram-load.mjs PATH_TO_BINARY [PAIRS=1..8]');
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
const phases = [
  { name: 'hot-repeated', bursts: bursts(wave => wave % lanes), ownerCallsEnabled: 0 },
  { name: 'hot-distinct', bursts: bursts((wave, lane) => (wave + lane) % lanes), ownerCallsEnabled: 0 },
  { name: 'cold-distinct', bursts: bursts((wave, lane) => lanes * (wave + 1) + lane), ownerCallsEnabled: waves * lanes },
  { name: 'post-pollution', bursts: serialHot, ownerCallsEnabled: lanes }
];
const corpus = makeCorpus();
assert.equal(new Set(corpus.map(item => item.digest.hash)).size, corpus.length);
const workloadHash = createHash('sha256').update(JSON.stringify({
  warmup: serialHot, phases, digests: corpus.map(item => item.digest)
})).digest('hex');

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
    const [address, inventory] = line.split(' inventory=');
    const loopback = /^127\.0\.0\.1:([1-9]\d{0,4})$/;
    const port = address.match(loopback)?.[1];
    assert.ok(port && Number(port) <= 65535);
    if (settings.FORGE_INVENTORY_PORT) {
      assert.ok(loopback.test(inventory), 'owner inventory is required');
    } else {
      assert.equal(inventory, undefined);
    }
    function connect(Service) {
      const client = new Service(address, credentials, { 'grpc.enable_retries': 0 });
      clients.push(client);
      return client;
    }
    const result = await work({ pid: child.pid, port, inventory, connect });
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
    const procRss = async pid => {
      const status = await readFile('/proc/' + pid + '/status', 'utf8');
      return Number(status.match(/^VmRSS:\s+(\d+) kB$/m)?.[1]);
    };
    [ownerKiB, frontendKiB] = await Promise.all([procRss(owner.pid), procRss(front.pid)]);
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

async function measure(owner, front, clients, phase, capacity) {
  const before = await counters(owner);
  const result = await sampleRss(owner, front, async () => {
    const outcomes = [];
    const started = performance.now();
    for (const burst of phase.bursts) {
      const replies = await Promise.all(burst.map((key, lane) => readBlob(clients[lane], key)));
      outcomes.push(...replies);
      if (replies.some(reply => reply.error)) break;
    }
    return summarize(outcomes, performance.now() - started);
  });
  const ownerReads = counterDelta(before, await counters(owner));
  const planned = phase.bursts.flat().length;
  const expected = capacity ? phase.ownerCallsEnabled : planned;
  // Only the repeated-key baseline can join an ongoing owner load.
  const validJoins = ownerReads.joined === 0 || (capacity === 0 && phase.name === 'hot-repeated');
  return { phase: phase.name, planned, ...result, ownerReads, expectedOwnerReads: expected,
    passed: result.verified === planned && ownerReads.total === expected && validJoins };
}

async function trial(root, capacity) {
  const dir = await mkdtemp(join(root, 'store-'));
  try {
    return await withServer(dir, [dir, '0'], {
      FORGE_INVENTORY_PORT: '0', FORGE_MAX_BYTES: String(ownerBytes)
    }, async owner => {
      await seedOwner(owner);
      return withServer(dir, ['frontend', owner.port, '0'], {
        FORGE_FRONTEND_RAM_BYTES: String(capacity), FORGE_SHARE_READS: '0'
      }, async front => {
        const clients = hot.map(() => front.connect(ByteStream));
        await Promise.all(clients.map(client => promisify(client.waitForReady.bind(client))(Date.now() + callTimeoutMs)));
        for (const [lane, key] of hot.entries()) {
          const result = await readBlob(clients[lane], key);
          assert.equal(result.error, null, 'warmup read failed');
        }
        const warmupOwnerReads = counterDelta({ origin: 0, joined: 0 }, await counters(owner));
        assert.deepEqual(warmupOwnerReads, { origin: lanes, joined: 0, total: lanes }, 'warmup must start cold');
        const results = [];
        for (const phase of phases) {
          const result = await measure(owner, front, clients, phase, capacity);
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

const sha256 = await binaryHash();
const root = await mkdtemp(join(tmpdir(), 'forge-ram-load-'));
try {
  const machine = {
    os: process.platform, release: release(), arch: process.arch, cpu: cpus()[0]?.model ?? null,
    logicalCpus: cpus().length, memoryBytes: totalmem(), fsType: (await statfs(root)).type
  };
  for (let pair = 1; pair <= pairs; pair++) {
    const order = pair % 2 ? [0, enabledBytes] : [enabledBytes, 0];
    const trials = [];
    for (const capacity of order) trials.push(await trial(root, capacity));
    const passed = trials.every(trial => trial.passed);
    console.log(JSON.stringify({
      workload: 'native-ram-load-v1', pair, workloadHash, binarySha256: sha256, seed, objectBytes, lanes, waves,
      ownerBytes, node: process.version, machine, rssSource, sampleIntervalMs, trials, passed
    }));
    if (!passed) {
      process.exitCode = 1;
      break;
    }
  }
} finally {
  await rm(root, { recursive: true, force: true });
}
