// Run with Node 24 and a Linux release binary. Four paired trials by default.
// node scripts/native-degraded-read.mjs native/service/target/release/forge-service [1–6]
// Each pair uses fresh routers and the same three disposable owner stores.
// FORGE_CLUSTER_READ_FALLBACK=1 enables a 200 ms first-frame budget on the
// primary only. A deferred primary can still be retried after both alternates.
// One stalled request per arm per pair gives descriptive tail samples.
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdirSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { get } from 'node:http';
import { tmpdir } from 'node:os';
import { basename, join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { blob } from './lib/native-store.mjs';
import { distribution } from './lib/pressure-validation.mjs';

const [file, count = '4', ...extra] = process.argv.slice(2);
assert.ok(file && /^[1-6]$/.test(count) && !extra.length,
  'Usage: node scripts/native-degraded-read.mjs FORGE_SERVICE [1–6]');
const binary = resolve(file);
const defs = loader.loadSync([
  'build/bazel/remote/execution/v2/remote_execution.proto', 'google/bytestream/bytestream.proto'
], { includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String });
const packages = grpc.loadPackageDefinition(defs);
const { ContentAddressableStorage } = packages.build.bazel.remote.execution.v2;
const { ByteStream } = packages.google.bytestream;
const { OK, NOT_FOUND, CANCELLED, RESOURCE_EXHAUSTED } = grpc.status;
const root = mkdtempSync(join(tmpdir(), 'forge-read-fallback-'));
const controller = new AbortController();
const { signal } = controller;
const active = new Map();
const deadline = (ms = 8000) => ({ deadline: Date.now() + ms });
const hot = blob(Buffer.from(Uint8Array.from({ length: 160001 }, (_, i) => (i * 11 + (i >>> 12)) & 255)));
const sole = blob(Buffer.from('valid bytes on the deferred owner only'));
const env = { PATH: process.env.PATH };
const report = { workload: 'forge-degraded-read-v1', binary: basename(binary), platform: process.platform,
  arch: process.arch, pairs: [] };

function kill() {
  for (const child of active.keys()) if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
}
const interrupt = name => controller.abort(Error('Interrupted by ' + name));
process.once('SIGTERM', interrupt);
process.once('SIGINT', interrupt);
process.once('exit', kill);
signal.addEventListener('abort', kill, { once: true });
const alarm = setTimeout(() => controller.abort(Error('Read workload exceeded 65 seconds')), 65000);

async function serve(name, ports, enabled = false) {
  signal.throwIfAborted();
  const dir = join(root, name);
  mkdirSync(dir, { mode: 0o700, recursive: true });
  const args = ports ? ['cluster', dir, '0', ports.join(',')] : [dir, '0'];
  const child = spawn(binary, args, {
    cwd: dir, env: ports ? { ...env, FORGE_INVENTORY_PORT: '0',
      FORGE_CLUSTER_READ_FALLBACK: enabled ? '1' : '0' } : env, stdio: ['ignore', 'pipe', 'inherit']
  });
  let error;
  child.once('error', reason => { error = reason; });
  const clients = [];
  const closed = new Promise(resolve => child.once('close', (code, reason) => {
    active.delete(child);
    for (const client of clients) client.close();
    resolve({ code, reason });
  }));
  async function stop() {
    if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
    const done = await Promise.race([closed, sleep(3000, null, { ref: false })]);
    if (!done) {
      child.stdout.destroy();
      child.unref();
      for (const client of clients) client.close();
      throw Error(name + ' did not exit after SIGKILL');
    }
  }
  active.set(child, stop);
  const lines = createInterface({ input: child.stdout });
  try {
    const [line] = await Promise.race([
      once(lines, 'line', { signal: AbortSignal.any([signal, AbortSignal.timeout(10000)]) }),
      closed.then(({ code, reason }) => { throw error ?? Error(name + ' exited at startup (' + (reason ?? code) + ')'); })
    ]);
    const match = /^127\.0\.0\.1:([1-9]\d{0,4})(?: inventory=(127\.0\.0\.1:[1-9]\d{0,4}))?$/.exec(line);
    assert.ok(match && Boolean(ports) === Boolean(match[2]));
    signal.throwIfAborted();
    const connect = Service => {
      const client = new Service('127.0.0.1:' + match[1], grpc.credentials.createInsecure(), {
        'grpc.enable_retries': 0, 'grpc.enable_http_proxy': 0, 'grpc.max_receive_message_length': 256 << 10
      });
      clients.push(client);
      return client;
    };
    const cas = connect(ContentAddressableStorage);
    return { child, stop, port: match[1], metrics: match[2], stream: connect(ByteStream),
      rpc: (method, fields) => promisify(cas[method].bind(cas))({ ...fields, digestFunction: 1 }, deadline()) };
  } finally {
    lines.close();
    child.stdout.resume();
  }
}

async function until(check, ms, failure) {
  const end = performance.now() + ms;
  do {
    signal.throwIfAborted();
    if (await check()) return;
    await sleep(20, undefined, { signal });
  } while (performance.now() < end);
  assert.fail(failure);
}

async function pause({ child }) {
  assert.ok(child.kill('SIGSTOP'));
  await until(async () => {
    if (process.platform === 'linux') return /^State:\s+T\b/m.test(readFileSync('/proc/' + child.pid + '/status', 'utf8'));
    const { stdout } = await promisify(execFile)('/bin/ps', ['-o', 'state=', '-p', String(child.pid)], {
      env, timeout: 500, killSignal: 'SIGKILL', maxBuffer: 1024
    });
    return /^\s*T/.test(stdout);
  }, 1500, 'owner did not stop');
}

function resume({ child }) {
  assert.ok(child.kill('SIGCONT'));
}

async function metrics(router) {
  const response = await new Promise((resolve, reject) => {
    get('http://' + router.metrics + '/metrics', { agent: false,
      signal: AbortSignal.any([signal, AbortSignal.timeout(1000)]) }, resolve).once('error', reject);
  });
  let text = '';
  try {
    assert.equal(response.statusCode, 200);
    for await (const chunk of response) {
      assert.ok(text.length + chunk.length < 8192);
      text += chunk.toString();
    }
  } finally {
    response.destroy();
  }
  const counter = name => [0, 1, 2].map(member => {
    const match = text.match(new RegExp('^forge_mirror_' + name + '_total\\{group="0",peer="' + member + '"\\} (\\d+)$', 'm'));
    assert.ok(match, 'missing mirror metric ' + name);
    return Number(match[1]);
  });
  return { attempts: counter('read_attempts'), selected: counter('read_selected_items'),
    deadlines: counter('deadline_failures') };
}

const delta = (after, before) => after.map((value, i) => value - before[i]);
const total = values => values.reduce((sum, value) => sum + value, 0);

function read(router, item, start = 0, count = item.data.length) {
  const begin = performance.now();
  const end = start + count;
  let offset = start;
  let firstMs;
  const stream = router.stream.read({
    resourceName: 'blobs/' + item.digest.hash + '/' + item.digest.sizeBytes, readOffset: start, readLimit: count
  }, deadline());
  const done = new Promise((resolve, reject) => {
    stream.on('data', ({ data }) => {
      firstMs ??= performance.now() - begin;
      try {
        assert.ok(data.length > 0 && offset + data.length <= end);
        assert.deepEqual(data, item.data.subarray(offset, offset + data.length), 'wrong replica bytes');
      } catch (error) {
        reject(error);
        stream.cancel();
      }
      offset += data.length;
    });
    stream.on('error', error => resolve({ code: error.code, firstMs, bytes: offset - start, ms: performance.now() - begin }));
    stream.on('end', () => {
      if (offset !== end) reject(Error('successful read ended before all bytes'));
      else resolve({ code: OK, firstMs, bytes: offset - start, ms: performance.now() - begin });
    });
  });
  // Metrics and fault setup may run before the caller awaits the result.
  void done.catch(() => {});
  return { done, cancel: () => stream.cancel() };
}

async function verified(call) {
  const result = await call.done;
  signal.throwIfAborted();
  assert.equal(result.code, OK);
  return result;
}

async function warm(router) {
  for (let member = 0; member < 3; member++) await verified(read(router, hot));
  assert.deepEqual((await metrics(router)).attempts, [1, 1, 1]);
}

async function trial(owners, enabled) {
  const router = await serve('router-' + Number(enabled), owners.map(owner => owner.port), enabled);
  try {
    await warm(router);
    const before = await metrics(router);
    await pause(owners[0]);
    const result = await verified(read(router, hot, 65521, 68888));
    const after = await metrics(router);
    return { enabled, ...result, attempts: delta(after.attempts, before.attempts),
      selected: delta(after.selected, before.selected), ownerDeadlines: delta(after.deadlines, before.deadlines) };
  } finally {
    if (!signal.aborted) resume(owners[0]);
    await router.stop();
  }
}

async function fallbackLast(owners) {
  const router = await serve('router-sole', owners.map(owner => owner.port), true);
  try {
    await warm(router);
    const before = (await metrics(router)).attempts;
    await pause(owners[0]);
    const pending = read(router, sole);
    await until(async () => delta((await metrics(router)).attempts, before)[0] === 2, 2000,
      'router did not retry the deferred primary after both fallback misses');
    assert.deepEqual(delta((await metrics(router)).attempts, before), [2, 1, 1]);
    resume(owners[0]);
    const result = await verified(pending);
    for (const owner of owners.slice(1)) {
      const { responses } = await owner.rpc('batchReadBlobs', { digests: [sole.digest] });
      assert.deepEqual(responses.map(reply => reply.digest), [sole.digest]);
      assert.deepEqual(responses.map(reply => reply.status.code), [NOT_FOUND]);
      assert.equal(responses[0].data?.length ?? 0, 0);
    }
    return { attempts: [2, 1, 1], bytes: result.bytes };
  } finally {
    if (!signal.aborted) resume(owners[0]);
    await router.stop();
  }
}

async function cancelWhileStalled(owners) {
  const router = await serve('router-cancel', owners.map(owner => owner.port), true);
  try {
    await warm(router);
    const before = (await metrics(router)).attempts;
    for (const owner of owners) await pause(owner);
    const inflight = Array.from({ length: 4 }, () => read(router, hot));
    await until(async () => total(delta((await metrics(router)).attempts, before)) >= 8, 1750,
      'four reads did not switch from their primary attempts');
    const refused = await read(router, hot).done;
    assert.equal(refused.code, RESOURCE_EXHAUSTED);
    assert.equal(refused.bytes, 0);
    assert.equal(total(delta((await metrics(router)).attempts, before)), 8);
    for (const call of inflight) call.cancel();
    const cancelled = await Promise.all(inflight.map(call => call.done));
    assert.ok(cancelled.every(result => result.code === CANCELLED && result.bytes === 0));
    for (const owner of owners) resume(owner);
    const returned = await Promise.all(Array.from({ length: 4 }, () => verified(read(router, hot))));
    return { admitted: 4, ownerAttemptsBeforeCancellation: 8, refused: 1, cancelled: 4, recovered: returned.length };
  } finally {
    if (!signal.aborted) for (const owner of owners) resume(owner);
    await router.stop();
  }
}

try {
  const owners = [];
  for (let member = 0; member < 3; member++) {
    const owner = await serve('owner-' + member);
    const items = member === 0 ? [hot, sole] : [hot];
    const { responses } = await owner.rpc('batchUpdateBlobs', { requests: items });
    assert.deepEqual(responses.map(reply => reply.digest), items.map(item => item.digest));
    assert.ok(responses.every(reply => (reply.status?.code ?? OK) === OK));
    owners.push(owner);
  }
  for (let pair = 0; pair < Number(count); pair++) {
    const order = pair % 2 ? [true, false] : [false, true];
    const row = [];
    report.pairs.push(row);
    for (const enabled of order) {
      const result = await trial(owners, enabled);
      row.push(result);
      assert.deepEqual(result.attempts, [1, 1, 0]);
      assert.deepEqual(result.selected, [0, 1, 0]);
      if (enabled) {
        assert.ok(result.firstMs < 1500, 'first verified byte did not arrive within 1.5s with fallback enabled');
        assert.deepEqual(result.ownerDeadlines, [0, 0, 0]);
      } else {
        assert.ok(result.firstMs >= 4500, 'baseline never waited for the stalled owner');
        assert.deepEqual(result.ownerDeadlines, [1, 0, 0]);
      }
    }
  }
  report.fallbackLast = await fallbackLast(owners);
  report.cancellation = await cancelWhileStalled(owners);
} catch (error) {
  report.error = signal.aborted ? signal.reason.message : error.message;
  throw error;
} finally {
  clearTimeout(alarm);
  try {
    const stopped = await Promise.allSettled([...active.values()].map(stop => stop()));
    for (const result of stopped) if (result.status === 'rejected') throw result.reason;
    rmSync(root, { recursive: true, force: true });
  } catch (error) {
    report.cleanupError = error.message;
    throw error;
  } finally {
    if (!active.size) process.removeListener('exit', kill);
    process.removeListener('SIGINT', interrupt);
    process.removeListener('SIGTERM', interrupt);
    const completed = report.pairs.flat();
    report.latency = Object.fromEntries([false, true].map(enabled => {
      const samples = completed.filter(row => row.enabled === enabled);
      const measure = field => distribution(samples.map(row => Math.round(row[field] * 1e6)));
      return [enabled ? 'fallback' : 'baseline', {
        samples: samples.length, firstByte: measure('firstMs'), completion: measure('ms')
      }];
    }));
    console.log(JSON.stringify(report));
  }
}
