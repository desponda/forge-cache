// Second-hit frontend admission v1. All traffic stays on loopback.
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { blob } from './lib/native-store.mjs';

assert.equal(process.argv.length, 3, 'Usage: node scripts/native-ram-admission.mjs PATH_TO_BINARY');
const binary = resolve(process.argv[2]);
const defs = loader.loadSync([
  'build/bazel/remote/execution/v2/remote_execution.proto', 'google/bytestream/bytestream.proto'
], { includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true });
const services = grpc.loadPackageDefinition(defs);
const { ContentAddressableStorage } = services.build.bazel.remote.execution.v2;
const { ByteStream } = services.google.bytestream;
const { OK, ABORTED, CANCELLED, DATA_LOSS, NOT_FOUND } = grpc.status;
const credentials = grpc.credentials.createInsecure();
const deadline = () => ({ deadline: Date.now() + 5000 });
const root = mkdtempSync(join(tmpdir(), 'forge-ram-admission-'));
const children = new Set();
const env = { PATH: process.env.PATH };
const kill = () => { for (const child of children) child.kill('SIGKILL'); };
process.on('exit', kill);

async function withServer(args, settings, run) {
  const child = spawn(binary, args, {
    cwd: root, env: { ...env, ...settings }, stdio: ['ignore', 'pipe', 'inherit']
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
    const signal = AbortSignal.timeout(10000);
    const [line] = await Promise.race([
      once(lines, 'line', { signal }),
      once(child, 'exit', { signal }).then(() => assert.fail('service exited before listening'))
    ]);
    const [address, inventory] = line.split(' inventory=');
    assert.match(address, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
    const connect = Service => {
      const client = new Service(address, credentials, { 'grpc.enable_retries': 0 });
      clients.push(client);
      return client;
    };
    const result = await run({ port: address.split(':')[1], inventory, connect });
    completed = true;
    return result;
  } finally {
    for (const client of clients) client.close();
    lines.close();
    if (children.has(child)) child.kill('SIGTERM');
    const timer = setTimeout(() => child.kill('SIGKILL'), 3000);
    try {
      const { code, signal } = await closed;
      if (completed) assert.ok(code === 0 || signal === 'SIGTERM', 'service did not stop cleanly');
    } finally {
      clearTimeout(timer);
    }
  }
}

const front = (port, budget, admission, run) => withServer(['frontend', String(port), '0'], {
  FORGE_FRONTEND_RAM_BYTES: String(budget), FORGE_FRONTEND_RAM_ADMISSION: admission
}, server => run(server.connect(ByteStream)));
const resource = item => 'blobs/' + item.digest.hash + '/' + item.digest.sizeBytes;
const read = (client, item, limit = 0) => client.read({ resourceName: resource(item), readLimit: limit }, deadline());

async function exact(client, item, limit) {
  const frames = [];
  for await (const { data } of read(client, item, limit)) {
    assert.ok(data.length > 0 && data.length <= 65536);
    frames.push(data);
  }
  assert.deepEqual(Buffer.concat(frames), item.data.subarray(0, limit || item.data.length));
}

async function fails(call, code) {
  await assert.rejects(async () => {
    for await (const frame of call) assert.fail('failed read disclosed ' + frame.data.length + ' bytes');
  }, { code });
}

async function ownerReads(owner) {
  const response = await fetch('http://' + owner.inventory + '/metrics', { signal: AbortSignal.timeout(5000) });
  assert.equal(response.status, 200);
  const counters = Object.fromEntries([...(await response.text()).matchAll(
    /^forge_cache_bytestream_reads_total\{role="(origin|joined)"\} (\d+)$/gm
  )].map(match => [match[1], Number(match[2])]));
  for (const role of ['origin', 'joined']) assert.ok(Number.isSafeInteger(counters[role]));
  return counters;
}

async function delta(owner, work, expected) {
  const before = await ownerReads(owner);
  await work();
  const after = await ownerReads(owner);
  assert.equal(after.joined, before.joined, 'serial reads cannot join an owner load');
  const origin = after.origin - before.origin;
  assert.equal(origin, expected);
  return origin;
}

async function realOwner() {
  const dir = mkdtempSync(join(root, 'owner-'));
  const size = (64 << 10) + 19;
  const items = Array.from({ length: 13 }, (_, id) => blob(Buffer.alloc(size, id)));
  const [hot, ...scan] = items;
  return withServer([dir, '0'], { FORGE_INVENTORY_PORT: '0' }, async owner => {
    assert.match(owner.inventory, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
    const cas = owner.connect(ContentAddressableStorage);
    const put = promisify(cas.batchUpdateBlobs.bind(cas));
    const { responses } = await put({ requests: items }, deadline());
    assert.equal(responses.length, items.length);
    for (const [index, response] of responses.entries()) {
      assert.equal(response.status?.code ?? OK, OK);
      assert.deepEqual(response.digest, items[index].digest);
    }

    async function mixed(admission, secondHit) {
      return front(owner.port, size, admission, async client => {
        const warmup = await delta(owner, async () => {
          await exact(client, hot);
          await exact(client, hot);
        }, secondHit ? 2 : 1);
        const reads = await delta(owner, async () => {
          for (const cold of scan) {
            await exact(client, cold);
            await exact(client, hot);
          }
        }, secondHit ? 12 : 24);
        if (secondHit) {
          const [candidate] = scan;
          // A second verified fill promotes this cold candidate and evicts hot.
          await delta(owner, () => exact(client, candidate), 1);
          await delta(owner, () => exact(client, candidate, 5), 0);
          await delta(owner, () => exact(client, hot), 1);
          await delta(owner, () => exact(client, candidate, 5), 0);
          await delta(owner, () => exact(client, hot), 1);
          await delta(owner, () => exact(client, hot, 5), 0);
        }
        return { warmup, mixed: reads };
      });
    }

    async function reusableCold(admission, expected) {
      return front(owner.port, size * 4, admission, async client => {
        const reads = [];
        for (const count of expected) {
          reads.push(await delta(owner, async () => {
            for (const item of scan.slice(0, 4)) await exact(client, item);
          }, count));
        }
        return reads;
      });
    }

    return {
      firstHit: await mixed(undefined, false),
      secondHit: await mixed('second-hit', true),
      coldFirstHit: await reusableCold('first-hit', [4, 0, 0]),
      coldSecondHit: await reusableCold('second-hit', [4, 4, 0])
    };
  });
}

async function scriptedOwner() {
  const cases = new Map([
    ['range', null], ['corrupt', DATA_LOSS], ['short', DATA_LOSS],
    ['missing', NOT_FOUND], ['terminal', ABORTED], ['cancel', CANCELLED],
    ['terminal-after-first', ABORTED]
  ].map(([kind, code]) => {
    const item = blob(Buffer.from('verified payload ' + kind));
    return [resource(item), { kind, code, item, calls: 0 }];
  }));
  const accepted = Promise.withResolvers();
  const cancelled = Promise.withResolvers();
  const complete = (call, data) => { call.write({ data }); call.end(); };
  const stub = new grpc.Server();
  stub.addService(ByteStream.service, {
    read(call) {
      const scenario = cases.get(call.request.resourceName);
      assert.ok(scenario && ++scenario.calls <= 3, 'unexpected owner dispatch');
      const { kind, item } = scenario;
      if (scenario.calls !== (kind === 'terminal-after-first' ? 2 : 1)) {
        complete(call, item.data);
        return;
      }
      switch (kind) {
        case 'range': complete(call, item.data.subarray(0, 3)); break;
        case 'corrupt': complete(call, Buffer.alloc(item.data.length)); break;
        case 'short': complete(call, item.data.subarray(1)); break;
        case 'missing': call.emit('error', { code: NOT_FOUND, details: 'missing' }); break;
        case 'terminal':
        case 'terminal-after-first':
          call.write({ data: item.data });
          call.emit('error', { code: ABORTED, details: 'owner failed after complete bytes' });
          break;
        case 'cancel':
          call.on('cancelled', cancelled.resolve);
          call.write({ data: item.data });
          accepted.resolve();
          break;
        default: assert.fail('unknown scripted read');
      }
    }
  });
  const wait = promise => Promise.race([
    promise, once(AbortSignal.timeout(3000), 'abort').then(() => assert.fail('owner cancellation check stalled'))
  ]);
  try {
    const port = await promisify(stub.bindAsync.bind(stub))('127.0.0.1:0', grpc.ServerCredentials.createInsecure());
    await front(port, 1024, 'second-hit', async client => {
      for (const scenario of cases.values()) {
        const { kind, code, item } = scenario;
        if (kind === 'terminal-after-first') await exact(client, item);
        if (kind === 'range') {
          await exact(client, item, 3);
        } else if (kind === 'cancel') {
          const call = read(client, item);
          const failure = fails(call, code);
          await wait(accepted.promise);
          call.cancel();
          await Promise.all([failure, wait(cancelled.promise)]);
        } else {
          await fails(read(client, item), code);
        }
        if (kind !== 'terminal-after-first') await exact(client, item);
        await exact(client, item);
        assert.equal(scenario.calls, 3, kind + ' must leave only two verified fills eligible');
        await exact(client, item, 3);
        assert.equal(scenario.calls, 3, kind + ' must serve the admitted range from RAM');
      }
    });
  } finally {
    stub.forceShutdown();
  }
}

try {
  await assert.rejects(promisify(execFile)(binary, ['frontend', '1', '0'], {
    cwd: root, env: { ...env, FORGE_FRONTEND_RAM_ADMISSION: 'unsupported' },
    timeout: 5000, killSignal: 'SIGKILL'
  }), { code: 1, stdout: '', stderr: /FORGE_FRONTEND_RAM_ADMISSION must be first-hit or second-hit/ });
  const originReads = await realOwner();
  await scriptedOwner();
  console.log(JSON.stringify({ fixture: 'native-ram-admission-v1', originReads }));
} finally {
  const closed = [...children].map(child => new Promise(resolve => child.once('close', resolve)));
  kill();
  await Promise.all(closed);
  rmSync(root, { recursive: true, force: true });
}
