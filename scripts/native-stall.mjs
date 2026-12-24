// Linux wire fixture for a connected but unresponsive replica.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdirSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { blob, digest } from './lib/native-store.mjs';

assert.equal(process.platform, 'linux', 'SIGSTOP fixture requires Linux /proc');
assert.equal(process.argv.length, 3, 'Usage: node scripts/native-stall.mjs PATH_TO_BINARY');
const binary = resolve(process.argv[2]);
const definitions = loader.loadSync([
  'build/bazel/remote/execution/v2/remote_execution.proto', 'google/bytestream/bytestream.proto'
], { includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true });
const packages = grpc.loadPackageDefinition(definitions);
const { ContentAddressableStorage, ActionCache } = packages.build.bazel.remote.execution.v2;
const { ByteStream } = packages.google.bytestream;
const { OK, NOT_FOUND, UNAVAILABLE, DEADLINE_EXCEEDED } = grpc.status;
const root = mkdtempSync(join(tmpdir(), 'forge-stall-'));
const children = new Map();
const kill = () => {
  for (const child of children.keys()) {
    child.kill('SIGCONT');
    child.kill('SIGKILL');
  }
};
process.on('exit', kill);
for (const signal of ['SIGINT', 'SIGTERM']) process.once(signal, () => process.exit(1));

const credentials = grpc.credentials.createInsecure();
const deadline = (ms = 9000) => ({ deadline: Date.now() + ms });

async function start(name, ports = []) {
  const dir = join(root, name);
  mkdirSync(dir, { mode: 0o700 });
  const env = { PATH: process.env.PATH };
  if (ports.length) env.FORGE_MIRROR_ACKS = '2';
  const args = ports.length ? ['cluster', dir, '0', ports.join(',')] : [dir, '0'];
  const child = spawn(binary, args, { cwd: dir, env, stdio: ['ignore', 'pipe', 'inherit'] });
  const closed = once(child, 'close').finally(() => children.delete(child));
  children.set(child, closed);
  const lines = createInterface({ input: child.stdout });
  try {
    const [address] = await Promise.race([
      once(lines, 'line', { signal: AbortSignal.timeout(10000) }),
      closed.then(() => assert.fail(name + ' exited before listening'))
    ]);
    assert.match(address, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
    const connect = Service => new Service(address, credentials, { 'grpc.enable_retries': 0 });
    const cas = connect(ContentAddressableStorage);
    const ac = connect(ActionCache);
    const bs = connect(ByteStream);
    const rpc = (client, method) => (body, ms) => promisify(client[method].bind(client))(body, deadline(ms));
    return {
      child, port: address.split(':')[1], bs,
      put: rpc(cas, 'batchUpdateBlobs'), read: rpc(cas, 'batchReadBlobs'), find: rpc(cas, 'findMissingBlobs'),
      update: rpc(ac, 'updateActionResult'), get: rpc(ac, 'getActionResult'), query: rpc(bs, 'queryWriteStatus'),
      close() {
        for (const client of [cas, ac, bs]) client.close();
      }
    };
  } finally {
    lines.close();
    child.stdout.resume();
  }
}

async function pause(owner) {
  assert.ok(owner.child.kill('SIGSTOP'));
  const end = performance.now() + 2000;
  while (performance.now() < end) {
    const stat = readFileSync('/proc/' + owner.child.pid + '/status', 'utf8');
    if (/^State:\s+T\b/m.test(stat)) return;
    await delay(10);
  }
  assert.fail('owner did not enter stopped process state');
}

async function put(server, item, ms) {
  const { responses } = await server.put({ requests: [item] }, ms);
  assert.equal(responses.length, 1);
  assert.deepEqual(responses[0].digest, item.digest);
  return responses[0].status?.code ?? OK;
}

async function readLedger(server, items) {
  const digests = items.map(item => item.digest);
  const { responses } = await server.read({ digests }, 3000);
  assert.deepEqual(responses.map(response => response.digest), digests);
  return responses.map((response, i) => {
    assert.equal(response.compressor, 0);
    const code = response.status?.code ?? OK;
    assert.ok(code === OK || code === NOT_FOUND, 'unexpected direct owner status ' + code);
    assert.deepEqual(response.data, code === OK ? items[i].data : Buffer.alloc(0));
    return code;
  });
}

function upload(router, item, resourceName) {
  return new Promise((resolve, reject) => {
    const call = router.bs.write(deadline(), (error, reply) => error ? reject(error) : resolve(reply));
    call.end({ resourceName, writeOffset: 0, data: item.data, finishWrite: true });
  });
}

const initial = blob(Buffer.from('first write learns that a connected owner is stalled'));
const fast = blob(Buffer.from('fresh unary write during known outage'));
const stream = blob(Buffer.alloc(131073, 97));
const refused = blob(Buffer.from('fresh write while two owners are stopped'));
const ledger = [initial, fast, stream];
const resourceName = 'uploads/stalled-owner-fixture/blobs/' + stream.digest.hash + '/' + stream.digest.sizeBytes;
const action = { actionDigest: digest(Buffer.from('stalled-owner-fixture-action')) };
const actionResult = { outputFiles: ledger.map((item, i) => ({ path: i + '.o', digest: item.digest })) };
const outputs = reply => reply.outputFiles.map(({ path, digest }) => ({ path, digest }));

async function exercise(router, owners) {
  let initialMs, cooldownMs;
  // Establish the router's owner channels before withholding replies.
  const warmup = blob(Buffer.from('healthy channel warmup'));
  assert.equal(await put(router, warmup), OK);
  for (const owner of owners) assert.deepEqual(await readLedger(owner, [warmup]), [OK]);
  try {
    await pause(owners[0]);
    const dispatch = performance.now();
    assert.equal(await put(router, initial), OK);
    initialMs = performance.now() - dispatch;
    assert.ok(initialMs >= 4500, 'first write did not wait for the stalled replica deadline: ' + initialMs);

    const begun = performance.now();
    function checkBudget(operation) {
      const elapsed = performance.now() - begun;
      assert.ok(elapsed < 4000, operation + ' exceeded the 4s cooldown phase budget after ' + elapsed.toFixed(1) + ' ms');
      return elapsed;
    }
    assert.equal(await put(router, fast), OK);
    checkBudget('batch update');
    assert.equal((await upload(router, stream, resourceName)).committedSize, stream.digest.sizeBytes);
    checkBudget('ByteStream upload');
    assert.deepEqual(outputs(await router.update({ ...action, actionResult })), actionResult.outputFiles);
    checkBudget('action publication');
    assert.deepEqual((await router.find({ blobDigests: ledger.map(item => item.digest) })).missingBlobDigests, []);
    checkBudget('presence');
    const status = await router.query({ resourceName });
    assert.equal(status.complete, true);
    assert.equal(status.committedSize, stream.digest.sizeBytes);
    cooldownMs = checkBudget('upload completion status');

    for (const owner of owners.slice(1)) assert.deepEqual(await readLedger(owner, ledger), [OK, OK, OK]);
    await pause(owners[1]);
    const secondFailureStart = performance.now();
    const code = await put(router, refused, 15000).catch(error => error.code);
    assert.ok([UNAVAILABLE, DEADLINE_EXCEEDED].includes(code), 'two stopped replicas returned status ' + code);
    assert.ok(performance.now() - secondFailureStart < 13000, 'two-replica refusal reached the client deadline');
  } finally {
    for (const owner of owners) owner.child.kill('SIGCONT');
  }

  const until = performance.now() + 30000;
  for (;;) {
    const copies = await Promise.all(owners.map(owner => readLedger(owner, ledger)));
    if (copies.every(codes => codes.every(code => code === OK))) break;
    assert.ok(performance.now() < until, 'automatic repair did not restore all acknowledged bytes within 30s');
    await delay(150);
  }
  assert.deepEqual(outputs(await router.get(action)), actionResult.outputFiles);
  console.log(JSON.stringify({ fixture: 'stalled-mirror-v1', initialMs, cooldownMs, acknowledgedObjects: ledger.length }));
}

const servers = [];
try {
  for (let i = 0; i < 3; i++) servers.push(await start('owner' + i));
  const owners = servers.slice();
  const router = await start('router', owners.map(owner => owner.port));
  servers.push(router);
  await exercise(router, owners);
} finally {
  for (const server of servers) server.close();
  const closed = [...children.values()];
  kill();
  await Promise.allSettled(closed);
  rmSync(root, { recursive: true, force: true });
}
