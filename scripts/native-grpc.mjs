// Independent REAPI wire checks. Only the test client uses Node.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';

assert.equal(process.argv.length, 3, 'Usage: node scripts/native-grpc.mjs PATH_TO_BINARY');
const binary = resolve(process.argv[2]);
const defs = loader.loadSync('build/bazel/remote/execution/v2/remote_execution.proto', {
  includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true
});
const { Capabilities, ContentAddressableStorage } =
  grpc.loadPackageDefinition(defs).build.bazel.remote.execution.v2;
const { OK, INVALID_ARGUMENT, NOT_FOUND, RESOURCE_EXHAUSTED } = grpc.status;
const limit = 3 * 1024 ** 2;
const digest = data => ({
  hash: createHash('sha256').update(data).digest('hex'), sizeBytes: String(data.length)
});
const blob = data => ({ digest: digest(data), data });
const key = d => d.hash + '/' + d.sizeBytes;
const a = blob(Buffer.from([0, 1, 255]));
const b = blob(Buffer.from('second'));
const missing = blob(Buffer.from('bad'));
const empty = blob(Buffer.alloc(0));
const wrongSize = { ...b.digest, sizeBytes: '5' };
const compressed = { ...blob(Buffer.from('compressed')), compressor: 1 };
const x = blob(Buffer.alloc(limit / 2, 13));
const y = blob(Buffer.alloc(limit / 2, 29));
const extra = blob(Buffer.from('!'));

async function check(address, restarted) {
  const connect = Service => new Service(address, grpc.credentials.createInsecure(),
    { 'grpc.enable_retries': 0 });
  const cas = connect(ContentAddressableStorage);
  const caps = connect(Capabilities);
  const deadline = () => ({ deadline: Date.now() + 10000 });
  const rpc = method => body => promisify(cas[method].bind(cas))(
    { digestFunction: 1, ...body }, deadline());
  const read = rpc('batchReadBlobs'), update = rpc('batchUpdateBlobs');
  async function batch(write, cases) {
    const request = write ? { requests: cases.map(([item]) => item) }
      : { digests: cases.map(([item]) => item.digest), acceptableCompressors: [0] };
    const { responses } = await (write ? update : read)(request);
    const expected = new Map(cases.map(([item, status]) => [key(item.digest), { item, status }]));
    assert.equal(expected.size, cases.length);
    assert.equal(responses.length, cases.length);
    for (const result of responses) {
      const id = key(result.digest);
      assert.ok(expected.has(id), 'unexpected or duplicate ' + id);
      const { item, status } = expected.get(id);
      expected.delete(id);
      assert.equal(result.status?.code ?? OK, status, id);
      if (write) continue;
      assert.equal(result.compressor, 0);
      if (status === OK) {
        assert.deepEqual(digest(result.data), item.digest);
        assert.ok(result.data.equals(item.data), id);
      } else assert.equal(result.data.length, 0, id);
    }
  }
  try {
    const { cacheCapabilities } = await promisify(caps.getCapabilities.bind(caps))({}, deadline());
    assert.deepEqual(cacheCapabilities.digestFunctions, [1]);
    assert.equal(cacheCapabilities.maxBatchTotalSizeBytes, String(limit));
    if (!restarted) {
      await batch(false, [[a, NOT_FOUND], [empty, OK]]);
      await batch(true, [[a, OK]]);
      await batch(false, [[a, OK]]);
      await batch(true, [
        [a, OK], [{ digest: missing.digest, data: a.data }, INVALID_ARGUMENT],
        [{ digest: wrongSize, data: b.data }, INVALID_ARGUMENT], [compressed, INVALID_ARGUMENT],
        [empty, OK], [b, OK]
      ]);
      await assert.rejects(read({ instanceName: 'other', digests: [a.digest] }), { code: INVALID_ARGUMENT });
      await assert.rejects(read({ digestFunction: 2, digests: [a.digest] }), { code: INVALID_ARGUMENT });
      await assert.rejects(update({ requests: [x, y, extra] }), { code: INVALID_ARGUMENT });
      await batch(false, [[x, NOT_FOUND], [y, NOT_FOUND]]);
      await batch(false, [[extra, NOT_FOUND]]);
      await batch(true, [[x, OK], [y, OK]]);
      await assert.rejects(read({ digests: [x.digest, y.digest, extra.digest] }), { code: INVALID_ARGUMENT });
      await assert.rejects(read({ digests: Array(4097).fill(empty.digest) }), { code: RESOURCE_EXHAUSTED });
      await assert.rejects(update({ requests: Array(4097).fill(empty) }), { code: RESOURCE_EXHAUSTED });
    }
    const { missingBlobDigests } = await rpc('findMissingBlobs')({
      blobDigests: [a.digest, missing.digest, empty.digest, b.digest, wrongSize]
    });
    assert.deepEqual(missingBlobDigests.map(key).sort(), [key(missing.digest), key(wrongSize)].sort());
    await batch(false, [
      [missing, NOT_FOUND], [a, OK], [compressed, NOT_FOUND], [b, OK], [empty, OK],
      [{ digest: wrongSize }, NOT_FOUND], [{ digest: { hash: 'invalid', sizeBytes: '1' } }, INVALID_ARGUMENT]
    ]);
    await batch(false, [[y, OK], [x, OK]]);
  } finally {
    cas.close();
    caps.close();
  }
}

async function trial(dir, restarted) {
  const child = spawn(binary, [dir, '0'], { cwd: dir, stdio: ['ignore', 'pipe', 'inherit'] });
  const lines = createInterface({ input: child.stdout });
  const closed = new Promise(done => child.once('close', done));
  try {
    const signal = AbortSignal.timeout(10000);
    const [address] = await Promise.race([
      once(lines, 'line', { signal }),
      once(child, 'exit', { signal }).then(() => { throw Error('server exited before listening'); })
    ]);
    assert.match(address, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
    assert.ok(Number(address.split(':')[1]) <= 65535);
    await check(address, restarted);
    assert.equal(child.exitCode, null);
    assert.equal(child.signalCode, null);
  } finally {
    lines.close();
    if (child.exitCode === null && child.signalCode === null) child.kill('SIGTERM');
    const timer = setTimeout(() => child.kill('SIGKILL'), 3000);
    try { await closed; } finally { clearTimeout(timer); }
  }
  assert.ok(child.signalCode === 'SIGTERM' || child.exitCode === 0, 'unexpected server shutdown');
}

const dir = mkdtempSync(join(tmpdir(), 'forge-native-grpc-'));
try {
  await trial(dir, false);
  await trial(dir, true);
  console.log('Native REAPI capabilities, missing blobs, CAS batches, limits and restart passed');
} finally {
  rmSync(dir, { recursive: true, force: true });
}
