// Bounded duplicate frontend fills on a scripted loopback owner.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { blob } from './lib/native-store.mjs';
import { ramCounters } from './lib/ram-metrics.mjs';

assert.equal(process.argv.length, 3, 'Usage: node scripts/native-ram-coalescing.mjs PATH_TO_BINARY');
const binary = resolve(process.argv[2]);
const defs = loader.loadSync('google/bytestream/bytestream.proto', {
  includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true
});
const { ByteStream } = grpc.loadPackageDefinition(defs).google.bytestream;
const { OK, CANCELLED, DATA_LOSS, RESOURCE_EXHAUSTED } = grpc.status;
const credentials = grpc.credentials.createInsecure();
const root = mkdtempSync(join(tmpdir(), 'forge-ram-coalescing-'));
const children = new Set();
const kill = () => { for (const child of children) child.kill('SIGKILL'); };
process.on('exit', kill);
const frameSize = 65536;
const objectBytes = frameSize + 19;
const resources = new Map();

function fixture(id) {
  const item = blob(Buffer.alloc(objectBytes, id));
  const name = 'blobs/' + item.digest.hash + '/' + item.digest.sizeBytes;
  const source = { data: item.data, name, hold: true, full: [], partial: 0 };
  resources.set(name, source);
  return source;
}

async function frontend(ownerPort, coalesce, admission, run) {
  const child = spawn(binary, ['frontend', String(ownerPort), '0'], {
    cwd: root, env: {
      PATH: process.env.PATH, FORGE_FRONTEND_RAM_BYTES: String(1 << 20),
      FORGE_FRONTEND_RAM_COALESCE: coalesce ? '1' : '0',
      FORGE_FRONTEND_METRICS_PORT: '0',
      FORGE_FRONTEND_RAM_ADMISSION: admission
    }, stdio: ['ignore', 'pipe', 'inherit']
  });
  children.add(child);
  const closed = new Promise(resolve => child.once('close', (code, signal) => {
    children.delete(child);
    resolve({ code, signal });
  }));
  const lines = createInterface({ input: child.stdout });
  let client, passed = false;
  try {
    const signal = AbortSignal.timeout(10000);
    const [line] = await Promise.race([
      once(lines, 'line', { signal }),
      once(child, 'exit', { signal }).then(() => assert.fail('frontend exited before listening'))
    ]);
    const [address, metrics] = line.split(' metrics=');
    assert.match(address, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
    assert.match(metrics, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
    client = new ByteStream(address, credentials, { 'grpc.enable_retries': 0 });
    await promisify(client.waitForReady.bind(client))(Date.now() + 5000);
    const result = await run(client, metrics);
    passed = true;
    return result;
  } finally {
    client?.close();
    lines.close();
    if (children.has(child)) child.kill('SIGTERM');
    const timer = setTimeout(() => child.kill('SIGKILL'), 3000);
    try {
      const { code, signal } = await closed;
      if (passed) assert.ok(code === 0 || signal === 'SIGTERM', 'frontend did not stop cleanly');
    } finally {
      clearTimeout(timer);
    }
  }
}

function read(client, source, readLimit = 0) {
  return client.read({ resourceName: source.name, readLimit }, { deadline: Date.now() + 10000 });
}

async function exact(call, expected) {
  const parts = [];
  try {
    for await (const { data } of call) {
      assert.ok(data.length > 0 && data.length <= frameSize);
      parts.push(data);
    }
  } catch (error) {
    assert.equal(parts.length, 0, 'failed read exposed payload frames');
    throw error;
  }
  assert.deepEqual(Buffer.concat(parts), expected);
}

async function fails(call, code) {
  await assert.rejects(async () => {
    for await (const { data } of call) assert.fail('failed read sent ' + data.length + ' bytes');
  }, { code });
}

async function until(check, message) {
  const end = performance.now() + 4000;
  while (!(await check())) {
    assert.ok(performance.now() < end, message);
    await delay(10);
  }
}

function finish(call, data) {
  assert.ok(!call.cancelled, 'attempted to complete a cancelled owner read');
  for (let i = 0; i < data.length; i += frameSize) call.write({ data: data.subarray(i, i + frameSize) });
  call.end();
}

function readGroup(client, source, count) {
  const refused = Promise.withResolvers();
  const done = Promise.all(Array.from({ length: count }, async () => {
    try {
      await exact(read(client, source), source.data);
      return OK;
    } catch (error) {
      if (!Number.isInteger(error.code)) throw error;
      if (error.code === RESOURCE_EXHAUSTED) refused.resolve();
      return error.code;
    }
  }));
  const early = done.then(() => assert.fail('all reads ended before the owner gate opened'));
  early.catch(() => {});
  return {
    done, early,
    saturation: () => Promise.race([
      refused.promise,
      early,
      once(AbortSignal.timeout(5000), 'abort').then(() => assert.fail('the transfer limit did not refuse a reader'))
    ])
  };
}

async function fillWave(client, metrics, source, coalesce) {
  const group = readGroup(client, source, coalesce ? 5 : 4);
  const calls = coalesce ? 1 : 4;
  await Promise.race([until(() => source.full.length >= calls, 'owner dispatch stalled'), group.early]);
  if (coalesce) await group.saturation();
  assert.equal(source.full.length, calls);
  for (const call of source.full) finish(call, source.data);
  assert.deepEqual((await group.done).sort(), coalesce ? [OK, OK, OK, OK, RESOURCE_EXHAUSTED] : [OK, OK, OK, OK]);
  assert.deepEqual(await ramCounters(metrics), {
    hits: 0, misses: 4, verified_fills: calls, failures: 0, coalesced_joins: coalesce ? 3 : 0
  });
  return source.full.length;
}

const isolationWaves = 8;
async function cancelledWaves(client, metrics) {
  for (let wave = 0; wave < isolationWaves; wave++) {
    const lost = fixture(10 + wave * 2);
    const live = fixture(11 + wave * 2);
    const before = await ramCounters(metrics);
    const cancelled = [read(client, lost), read(client, lost)];
    const stopped = Promise.all(cancelled.map(call => fails(call, CANCELLED)));
    const verified = Promise.all([exact(read(client, live), live.data), exact(read(client, live), live.data)]);
    await until(async () => {
      const stats = await ramCounters(metrics);
      return stats.coalesced_joins === before.coalesced_joins + 2 && lost.full.length === 1 && live.full.length === 1;
    }, 'two independent flights did not collect their waiters');
    for (const call of cancelled) call.cancel();
    await stopped;
    await until(() => lost.full[0].cancelled, 'all readers cancelled but their owner attempt survived');
    finish(live.full[0], live.data);
    await verified;
    const after = await ramCounters(metrics);
    assert.equal(after.failures - before.failures, 1);
    assert.equal(after.verified_fills - before.verified_fills, 1);
    lost.hold = false;
    await exact(read(client, lost), lost.data);
    await exact(read(client, lost), lost.data);
    assert.equal(lost.full.length, 3, 'a cancelled wave must not count toward admission');
    await exact(read(client, lost), lost.data);
    assert.equal(lost.full.length, 3, 'two clean fills must admit the previously cancelled digest');
  }
}

async function faults(client) {
  const shared = fixture(3);
  const driver = read(client, shared);
  const driverResult = fails(driver, CANCELLED);
  await until(() => shared.full.length >= 1, 'the first reader did not reach the owner');
  const surviving = readGroup(client, shared, 4);
  await surviving.saturation();
  assert.equal(shared.full.length, 1);
  driver.cancel();
  await driverResult;
  // The other three readers still wait on EOF. A partial relay can now get
  // the driver's released transfer slot without releasing the owner gate.
  await exact(read(client, shared, 3), shared.data.subarray(0, 3));
  assert.equal(shared.partial, 1);
  finish(shared.full[0], shared.data);
  assert.deepEqual((await surviving.done).sort(), [OK, OK, OK, RESOURCE_EXHAUSTED]);
  assert.equal(shared.full.length, 1);

  // The whole shared wave produced one verification. The next full read
  // must still dispatch under second-hit and is the one that admits it.
  shared.hold = false;
  await exact(read(client, shared), shared.data);
  assert.equal(shared.full.length, 2);
  await exact(read(client, shared), shared.data);
  assert.equal(shared.full.length, 2);

  const bad = fixture(4);
  const failures = readGroup(client, bad, 5);
  await until(() => bad.full.length >= 1, 'malformed owner read was not started');
  await failures.saturation();
  assert.equal(bad.full.length, 1);
  finish(bad.full[0], Buffer.alloc(objectBytes));
  assert.deepEqual((await failures.done).sort((a, b) => a - b),
    [RESOURCE_EXHAUSTED, DATA_LOSS, DATA_LOSS, DATA_LOSS, DATA_LOSS]);
  bad.hold = false;
  await exact(read(client, bad), bad.data);
  assert.equal(bad.full.length, 2);
  await exact(read(client, bad), bad.data);
  assert.equal(bad.full.length, 3);
  await exact(read(client, bad), bad.data);
  assert.equal(bad.full.length, 3);

  const abandoned = fixture(5);
  const call = read(client, abandoned);
  const ended = fails(call, CANCELLED);
  await until(() => abandoned.full.length === 1, 'sole reader did not reach the owner');
  // A partial read of the same digest takes its own relay while full verification waits.
  await exact(read(client, abandoned, 3), abandoned.data.subarray(0, 3));
  assert.equal(abandoned.partial, 1);
  call.cancel();
  await ended;
  await until(() => abandoned.full[0].cancelled, 'last cancellation left owner work running');
  abandoned.hold = false;
  await exact(read(client, abandoned), abandoned.data);
  assert.equal(abandoned.full.length, 2);
}

const stub = new grpc.Server();
stub.addService(ByteStream.service, {
  read(call) {
    const source = resources.get(call.request.resourceName);
    assert.ok(source, 'unexpected owner request');
    const limit = Number(call.request.readLimit);
    if (limit && limit < source.data.length) {
      source.partial++;
      finish(call, source.data.subarray(0, limit));
      return;
    }
    source.full.push(call);
    if (!source.hold) finish(call, source.data);
  }
});

try {
  const port = await promisify(stub.bindAsync.bind(stub))('127.0.0.1:0', grpc.ServerCredentials.createInsecure());
  const independent = await frontend(port, false, 'first-hit', (client, metrics) => fillWave(client, metrics, fixture(1), false));
  const coalesced = await frontend(port, true, 'first-hit', (client, metrics) => fillWave(client, metrics, fixture(2), true));
  await frontend(port, true, 'second-hit', faults);
  await frontend(port, true, 'second-hit', cancelledWaves);
  console.log(JSON.stringify({ fixture: 'native-ram-coalescing-v1', ownerCalls: { independent, coalesced }, isolationWaves }));
} finally {
  stub.forceShutdown();
  const closed = [...children].map(child => new Promise(resolve => child.once('close', resolve)));
  kill();
  await Promise.all(closed);
  rmSync(root, { recursive: true, force: true });
}
