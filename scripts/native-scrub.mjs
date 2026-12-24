import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { blob } from './lib/native-store.mjs';

assert.equal(process.argv.length, 3, 'Usage: node scripts/native-scrub.mjs BINARY');
const binary = resolve(process.argv[2]);
const definitions = loader.loadSync('build/bazel/remote/execution/v2/remote_execution.proto', {
  includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true
});
const { ContentAddressableStorage } = grpc.loadPackageDefinition(definitions).build.bazel.remote.execution.v2;
const { OK, NOT_FOUND, DATA_LOSS } = grpc.status;
const run = promisify(execFile);
const env = { PATH: process.env.PATH };
const root = mkdtempSync(join(tmpdir(), 'forge-scrub-'));
const action = join(root, 'actions');
const active = new Map();
const segment = 'payload.v1.seg';
const storeFiles = [segment, 'index.v1.redb'];
const [first, damaged, last] = [3, 6, 2].map(n => blob(Buffer.from(`forge-scrub-v1/${n}`)));
assert.deepEqual([first, damaged, last].map(item => item.digest.hash.slice(0, 8)), ['014ec30e', '0fe4dfba', '3fc74205']);
// Independent full rank sort for weights 1:1 moves buckets 19969 and 51007.
// Bucket 58383 stays in the original group. The prefixes above are in digest order.

process.on('exit', () => { for (const child of active.keys()) child.kill('SIGKILL'); });
for (const signal of ['SIGINT', 'SIGTERM']) process.once(signal, () => process.exit(1));

async function start(dir, port = '0', groups = []) {
  const child = spawn(binary, groups.length ? ['cluster', dir, port, ...groups] : [dir, port], {
    cwd: root, env: groups.length ? env : { ...env, FORGE_PREFILL_SOURCE: '1' },
    stdio: ['ignore', 'pipe', 'inherit']
  });
  const closed = once(child, 'close');
  let cas;
  async function stop() {
    cas?.close();
    if (child.pid && child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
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
    return { dir, port: address.split(':')[1], stop, call: (method, request) =>
      promisify(cas[method].bind(cas))({ digestFunction: 1, ...request }, { deadline: Date.now() + 10000 }) };
  } finally {
    lines.close();
    child.stdout.resume();
  }
}

async function command(...args) {
  const options = args[0] === 'scrub' ? { ...env, FORGE_SCRUB_PARALLEL: process.env.FORGE_SCRUB_PARALLEL } : env;
  const operation = run(binary, args.map(String), { cwd: root, env: options, timeout: 55000, killSignal: 'SIGKILL', maxBuffer: 32768 });
  active.set(operation.child, async () => {
    operation.child.kill('SIGKILL');
    await operation.catch(() => {});
  });
  try { return (await operation).stdout.trim(); } finally { active.delete(operation.child); }
}

const scrub = async (generation, group, limit, cursor = 'start') =>
  JSON.parse(await command('scrub', action, generation, group, limit, cursor));
const scrubError = pattern => error => error.code === 1 && error.stdout === '' && pattern.test(error.stderr);
const portsOf = owners => owners.map(owner => Number(owner.port));
const replica = (port, verified, missing = 0, corrupt = 0) => ({ port, verified, missing, corrupt });

function expectReport(report, { generation = '1', group = 0, scanned, checked = scanned, logicalBytes = 0,
  replicas, findings = [], next = 'done' }) {
  assert.deepEqual(report, { version: 1, generation, group, scanned, checked, historical: scanned - checked,
    logical_bytes: logicalBytes, replicas, findings, next_cursor: next });
}

async function put(owner, items) {
  const { responses } = await owner.call('batchUpdateBlobs', { requests: items });
  assert.deepEqual(responses.map(reply => reply.digest), items.map(item => item.digest));
  assert.ok(responses.every(reply => (reply.status?.code ?? OK) === OK));
}

async function verify(owner, item, code = OK) {
  const { responses } = await owner.call('batchReadBlobs', { digests: [item.digest] });
  assert.equal(responses.length, 1);
  assert.deepEqual(responses[0].digest, item.digest);
  assert.equal(responses[0].status?.code ?? OK, code);
  assert.deepEqual(responses[0].data, code === OK ? item.data : Buffer.alloc(0));
}

function flip(path, item) {
  const bytes = readFileSync(path);
  const offset = bytes.indexOf(item.data);
  assert.ok(offset >= 0 && offset === bytes.lastIndexOf(item.data));
  bytes[offset] ^= 1;
  writeFileSync(path, bytes);
}

function capture(owners) {
  const paths = owners.flatMap(owner => storeFiles.map(file => join(owner.dir, file)));
  paths.push(...[...storeFiles, 'members.v1', 'placement.v1'].map(file => join(action, file)));
  return paths.map(path => [path, readFileSync(path)]);
}

try {
  const dirs = Array.from({ length: 3 }, (_, i) => join(root, `owner${i}`));
  for (const dir of [...dirs, action]) mkdirSync(dir, { mode: 0o700 });
  const owners = await Promise.all(dirs.map(dir => start(dir)));
  const ports = portsOf(owners);
  const group = ports.join(',');
  const router = await start(action, '0', [group]);
  expectReport(await scrub(1, 0, 128), { scanned: 0, replicas: ports.map(port => replica(port, 0)) });
  for (const [i, owner] of owners.entries()) await put(owner, i === 2 ? [first, last] : [first, damaged, last]);

  const payload = join(dirs[0], segment);
  await owners[0].stop();
  const original = readFileSync(payload);
  flip(payload, damaged);
  owners[0] = await start(dirs[0], String(ports[0]));
  const before = capture(owners);
  const head = await scrub(1, 0, 1);
  assert.match(head.next_cursor, /^[0-9a-f]{64}:[0-9a-f]{64}$/);
  expectReport(head, { scanned: 1, logicalBytes: first.data.length, replicas: ports.map(port => replica(port, 1)),
    next: head.next_cursor });
  const cursor = head.next_cursor;
  const tail = await scrub(1, 0, 128, cursor);
  expectReport(tail, { scanned: 2, logicalBytes: damaged.data.length + last.data.length,
    replicas: [replica(ports[0], 1, 0, 1), replica(ports[1], 2), replica(ports[2], 1, 1)],
    findings: [{ hash: damaged.digest.hash, size: damaged.data.length, missing_ports: [ports[2]], corrupt_ports: [ports[0]] }] });
  for (const [path, content] of before) assert.deepEqual(readFileSync(path), content, path);
  await verify(owners[0], damaged, DATA_LOSS);
  await verify(owners[2], damaged, NOT_FOUND);
  await verify(router, damaged);

  await assert.rejects(command('reconcile', action, 1, 0, 128, cursor), scrubError(/invalid reconciliation cursor/));
  const reconciliation = await command('reconcile', action, 1, 0, 1, 'start');
  const otherCursor = /^scanned=1 verified=1 repaired=0 logical_bytes=16 next_cursor=(\S+)$/.exec(reconciliation)?.[1];
  assert.ok(otherCursor, reconciliation);
  await assert.rejects(scrub(1, 0, 128, otherCursor), scrubError(/invalid scrub cursor/));
  await assert.rejects(scrub(1, 0, 128, cursor + '!'), scrubError(/digest|cursor/));
  await assert.rejects(scrub(1, 0, 129, cursor), scrubError(/inventory rows/));

  await owners[2].stop();
  await assert.rejects(scrub(1, 0, 128, cursor), scrubError(/scrub inventory RPC (failed|timed out) for group 0/));
  const substituteDir = join(root, 'substitute');
  mkdirSync(substituteDir, { mode: 0o700 });
  const substitute = await start(substituteDir, String(ports[2]));
  await assert.rejects(scrub(1, 0, 128, cursor), scrubError(/scrub inventory RPC failed for group 0/));
  await substitute.stop();
  owners[2] = await start(dirs[2], String(ports[2]));
  assert.deepEqual(await scrub(1, 0, 128, cursor), tail);

  // Restore the disposable corruption and fill the missing copy explicitly.
  await owners[0].stop();
  writeFileSync(payload, original);
  owners[0] = await start(dirs[0], String(ports[0]));
  await put(owners[2], [damaged]);
  const clean = await scrub(1, 0, 128, cursor);
  expectReport(clean, { scanned: 2, logicalBytes: damaged.data.length + last.data.length,
    replicas: ports.map(port => replica(port, 2)) });

  const scratchDirs = Array.from({ length: 3 }, (_, i) => join(root, `scratch${i}`));
  const targets = Array.from({ length: 3 }, (_, i) => join(root, `target${i}`));
  for (const dir of [...scratchDirs, ...targets]) mkdirSync(dir, { mode: 0o700 });
  const scratch = await Promise.all(scratchDirs.map(dir => start(dir)));
  const newPorts = portsOf(scratch);
  const triple = newPorts.join(',');
  await router.stop();
  await Promise.all([...owners, ...scratch].map(owner => owner.stop()));
  assert.equal(await command('grow', action, 1, triple, ...dirs, ...targets),
    `generation=2 scanned_entries=9 moved_objects=2 logical_bytes=${first.data.length + last.data.length} copies=3 caught_up=2`);
  await assert.rejects(scrub(2, 0, 128, cursor), scrubError(/invalid scrub cursor/));
  await assert.rejects(scrub(1, 0, 128, cursor), scrubError(/scrub generation changed/));
  flip(payload, first); // The old corrupt bytes are historical and must be skipped.
  const expanded = [];
  for (const [i, dir] of [...dirs, ...targets].entries()) {
    expanded.push(await start(dir, String([...ports, ...newPorts][i])));
  }
  const oldHead = await scrub(2, 0, 1);
  assert.match(oldHead.next_cursor, /^[0-9a-f]{64}:[0-9a-f]{64}$/);
  expectReport(oldHead, { generation: '2', scanned: 1, checked: 0, replicas: ports.map(port => replica(port, 0)),
    next: oldHead.next_cursor });
  await assert.rejects(scrub(2, 1, 128, oldHead.next_cursor), scrubError(/invalid scrub cursor/));
  expectReport(await scrub(2, 0, 128, oldHead.next_cursor), { generation: '2', scanned: 2, checked: 1,
    logicalBytes: damaged.data.length, replicas: ports.map(port => replica(port, 1)) });
  expectReport(await scrub(2, 1, 128), { generation: '2', group: 1, scanned: 2,
    logicalBytes: first.data.length + last.data.length, replicas: newPorts.map(port => replica(port, 2)) });
  // This digest stayed in group zero. Group one has never owned it.
  await put(expanded[3], [damaged]);
  await assert.rejects(scrub(2, 1, 128), scrubError(/scrub found unexpected placement in group 1/));
  console.log('Verified read-only scrub findings, exclusive cursors, historical skips, transport refusal and retry');
} finally {
  await Promise.allSettled([...active.values()].map(stop => stop()));
  rmSync(root, { recursive: true, force: true });
}
