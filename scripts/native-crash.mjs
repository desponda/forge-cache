// Linux process loss only. File notifications do not identify commit boundaries.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { mkdtempSync, rmSync, watch } from 'node:fs';
import { fileURLToPath } from 'node:url';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { promisify } from 'node:util';

assert.equal(process.platform, 'linux');
assert.equal(process.argv.length, 3, 'Usage: node scripts/native-crash.mjs PATH_TO_BINARY');
const binary = resolve(process.argv[2]);
const defs = loader.loadSync('build/bazel/remote/execution/v2/remote_execution.proto', {
  includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true
});
const { ContentAddressableStorage } = grpc.loadPackageDefinition(defs).build.bazel.remote.execution.v2;
const { OK, NOT_FOUND, UNAVAILABLE } = grpc.status;
const hash = data => createHash('sha256').update(data).digest('hex');

async function run(dir, work) {
  const child = spawn(binary, [dir, '0'], { cwd: dir, stdio: ['ignore', 'pipe', 'inherit'] });
  const closed = once(child, 'exit');
  const stop = () => { if (child.pid) child.kill('SIGKILL'); };
  process.on('exit', stop);
  process.on('SIGTERM', stop);
  process.on('SIGINT', stop);
  const lines = createInterface({ input: child.stdout });
  let cas, killed = false;
  function kill() {
    assert.equal(killed, false);
    assert.ok(child.kill('SIGKILL'));
    killed = true;
  }
  try {
    const [address] = await Promise.race([
      once(lines, 'line', { signal: AbortSignal.timeout(10000) }),
      closed.then(() => { throw Error('server exited before listening'); })
    ]);
    assert.match(address, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
    cas = new ContentAddressableStorage(address, grpc.credentials.createInsecure(),
      { 'grpc.enable_retries': 0 });
    const rpc = method => body => promisify(cas[method].bind(cas))(
      { digestFunction: 1, ...body }, { deadline: Date.now() + 10000 });
    const update = rpc('batchUpdateBlobs'), read = rpc('batchReadBlobs');
    async function put(requests) {
      let reply;
      try {
        reply = await update({ requests });
      } catch (err) {
        if (killed && err.code === UNAVAILABLE) return false;
        throw err;
      }
      assert.equal(reply.responses.length, requests.length);
      for (const [i, response] of reply.responses.entries()) {
        assert.deepEqual(response.digest, requests[i].digest);
        assert.equal(response.status?.code ?? OK, OK);
      }
      return true;
    }
    async function verify(items, required) {
      const digests = items.map(item => item.digest);
      const { responses } = await read({ digests });
      assert.equal(responses.length, items.length);
      let hits = 0;
      for (const [i, response] of responses.entries()) {
        const { data, digest } = items[i];
        assert.deepEqual(response.digest, digest);
        if (response.status?.code === NOT_FOUND) {
          assert.equal(response.data.length, 0);
          continue;
        }
        assert.equal(response.status?.code ?? OK, OK);
        assert.equal(response.compressor, 0);
        assert.ok(response.data.equals(data), digest.hash);
        assert.equal(hash(response.data), digest.hash);
        hits++;
      }
      assert.ok(hits === 0 || hits === items.length, 'partially published RPC');
      if (required !== undefined) assert.equal(hits === items.length, required);
      const { missingBlobDigests } = await rpc('findMissingBlobs')({ blobDigests: digests });
      assert.deepEqual(missingBlobDigests, hits ? [] : digests);
      return hits === items.length;
    }
    await work({ put, verify, kill });
  } finally {
    lines.close();
    child.stdout.destroy();
    cas?.close();
    if (!killed && child.exitCode === null && child.signalCode === null) child.kill('SIGTERM');
    const timeout = setTimeout(stop, 3000);
    try { await closed; } finally {
      clearTimeout(timeout);
      process.off('exit', stop);
      process.off('SIGTERM', stop);
      process.off('SIGINT', stop);
    }
  }
  assert.deepEqual([child.exitCode, child.signalCode], killed ? [null, 'SIGKILL'] : [0, null]);
}

async function trial(dir, seed, cut) {
  let state = seed;
  function blob(length) {
    const data = Buffer.alloc(length);
    for (let i = 0; i < length; i++) {
      state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
      data[i] = state >>> 24;
    }
    return { data, digest: { hash: hash(data), sizeBytes: String(length) } };
  }
  const anchors = Array.from({ length: 8 }, () => blob(16384));
  const large = Array.from({ length: 8 }, () => blob(384 * 1024));
  const groups = cut === 'ack' ? large.map(b => [b]) : [large];
  const after = [blob(65536), blob(560000)];
  const keys = [...anchors, ...large, ...after].map(item => item.digest.hash);
  assert.equal(new Set(keys).size, keys.length);
  let acknowledged;

  await run(dir, async ({ put, kill }) => {
    await Promise.all(anchors.map(async item => assert.ok(await put([item]))));
    if (cut === 'ack') {
      let first = true;
      acknowledged = await Promise.all(groups.map(async group => {
        const ok = await put(group);
        if (first) {
          assert.ok(ok);
          first = false;
          kill();
        }
        return ok;
      }));
    } else {
      const watcher = watch(join(dir, cut));
      try {
        const trigger = once(watcher, 'change', { signal: AbortSignal.timeout(10000) })
          .then(([event]) => {
            assert.equal(event, 'change');
            kill();
          });
        [acknowledged] = await Promise.all([Promise.all(groups.map(put)), trigger]);
      } finally {
        watcher.close();
      }
    }
  });

  const published = [];
  await run(dir, async ({ put, verify, kill }) => {
    await verify(anchors, true);
    for (const [i, group] of groups.entries()) {
      published.push(await verify(group, acknowledged[i] ? true : undefined));
    }
    await verify(after, false);
    assert.ok(await put(after));
    kill();
  });
  await run(dir, async ({ verify }) => {
    await verify(anchors, true);
    await verify(after, true);
    for (const [i, group] of groups.entries()) await verify(group, published[i]);
  });
  console.log(JSON.stringify({ seed, cut, acknowledged, published }));
}

for (const seed of [42, 43, 44]) {
  for (const cut of ['payload.v1.seg', 'index.v1.redb', 'ack']) {
    const dir = mkdtempSync(join(tmpdir(), 'forge-crash-'));
    try { await trial(dir, seed, cut); }
    finally { rmSync(dir, { recursive: true, force: true }); }
  }
}
