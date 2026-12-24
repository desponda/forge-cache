// Verify offline eviction at the REAPI boundary, including after a CAS refill.
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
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

assert.equal(process.argv.length, 3, 'Usage: node scripts/native-evict.mjs PATH_TO_BINARY');
const binary = resolve(process.argv[2]);
const defs = loader.loadSync('build/bazel/remote/execution/v2/remote_execution.proto', {
  includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true
});
const { ContentAddressableStorage, ActionCache, ActionResult } =
  grpc.loadPackageDefinition(defs).build.bazel.remote.execution.v2;
const { OK, NOT_FOUND } = grpc.status;
const digest = data => ({
  hash: createHash('sha256').update(data).digest('hex'), sizeBytes: String(data.length)
});
const blob = data => ({ data, digest: digest(data) });
const retained = blob(Buffer.alloc(256 * 1024, 7));
const victim = blob(Buffer.concat([retained.data, Buffer.from('exclusive suffix')]));
const files = [retained, victim];
const action = (name, result) => ({
  actionDigest: digest(Buffer.from(name)),
  actionResult: ActionResult.deserialize(ActionResult.serialize(result))
});
const retainedAction = action('keep', {
  outputFiles: [{ path: 'keep.o', digest: retained.digest }], stdoutDigest: retained.digest
});
const actions = [
  retainedAction,
  action('outputs', {
    outputFiles: [{ path: 'a.o', digest: victim.digest }, { path: 'b.o', digest: victim.digest }]
  }),
  action('stdout', { stdoutDigest: victim.digest }),
  action('stderr', { stderrDigest: victim.digest })
];
const dir = mkdtempSync(join(tmpdir(), 'forge-evict-'));
const evict = () => promisify(execFile)(binary, ['maintenance', 'evict', dir, victim.digest.hash], {
  cwd: dir, timeout: 10000, killSignal: 'SIGKILL'
});

async function serve(work) {
  const child = spawn(binary, [dir, '0'], { cwd: dir, stdio: ['ignore', 'pipe', 'inherit'] });
  const exited = once(child, 'exit');
  const lines = createInterface({ input: child.stdout });
  const stop = () => { if (child.pid) child.kill('SIGKILL'); };
  for (const event of ['exit', 'SIGTERM', 'SIGINT']) process.on(event, stop);
  let cas, ac;
  try {
    const [address] = await Promise.race([
      once(lines, 'line', { signal: AbortSignal.timeout(10000) }),
      exited.then(() => { throw Error('server exited before listening'); })
    ]);
    assert.match(address, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
    const connect = Service => new Service(address, grpc.credentials.createInsecure(),
      { 'grpc.enable_retries': 0 });
    cas = connect(ContentAddressableStorage);
    ac = connect(ActionCache);
    const rpc = (client, method) => body => promisify(client[method].bind(client))(
      { digestFunction: 1, ...body }, { deadline: Date.now() + 10000 });
    async function put(requests) {
      const { responses } = await rpc(cas, 'batchUpdateBlobs')({ requests });
      assert.equal(responses.length, requests.length);
      for (const [i, response] of responses.entries()) {
        assert.deepEqual(response.digest, requests[i].digest);
        assert.equal(response.status?.code ?? OK, OK);
      }
    }
    async function verify({ present, invalidated }) {
      const digests = files.map(item => item.digest);
      const { missingBlobDigests } = await rpc(cas, 'findMissingBlobs')({ blobDigests: digests });
      assert.deepEqual(missingBlobDigests, present ? [] : [victim.digest]);
      const { responses } = await rpc(cas, 'batchReadBlobs')({ digests });
      assert.equal(responses.length, files.length);
      for (const [i, response] of responses.entries()) {
        const hit = files[i] === retained || present;
        assert.deepEqual(response.digest, files[i].digest);
        assert.equal(response.status?.code ?? OK, hit ? OK : NOT_FOUND);
        assert.equal(response.compressor, 0);
        assert.ok(response.data.equals(hit ? files[i].data : Buffer.alloc(0)));
      }
      for (const action of actions) {
        const get = rpc(ac, 'getActionResult')({ actionDigest: action.actionDigest });
        if (invalidated && action !== retainedAction) await assert.rejects(get, { code: NOT_FOUND });
        else assert.deepEqual(await get, action.actionResult);
      }
    }
    await work({ put, verify, update: rpc(ac, 'updateActionResult') });
    assert.equal(child.exitCode, null);
    assert.equal(child.signalCode, null);
  } finally {
    lines.close();
    child.stdout.destroy();
    cas?.close();
    ac?.close();
    if (child.pid && child.exitCode === null && child.signalCode === null) child.kill('SIGTERM');
    const timer = setTimeout(stop, 3000);
    try { await exited; } finally {
      clearTimeout(timer);
      for (const event of ['exit', 'SIGTERM', 'SIGINT']) process.off(event, stop);
    }
  }
  assert.ok(child.signalCode === 'SIGTERM' || child.exitCode === 0);
}

try {
  await serve(async ({ put, update, verify }) => {
    await put(files);
    for (const action of actions) assert.deepEqual(await update(action), action.actionResult);
    await assert.rejects(evict(), { code: 1 });
    await verify({ present: true, invalidated: false });
  });
  assert.equal((await evict()).stdout, 'evicted=1 invalidations=3 reclaimed_bytes=16\n');
  assert.equal((await evict()).stdout, 'evicted=0 invalidations=0 reclaimed_bytes=0\n');
  await serve(async ({ put, verify }) => {
    await verify({ present: false, invalidated: true });
    await put([victim]);
    // An output existence check alone would now expose a stale result.
    await verify({ present: true, invalidated: true });
  });
  await serve(({ verify }) => verify({ present: true, invalidated: true }));
  console.log('Offline eviction, shared CAS bytes and selective action invalidation passed');
} finally {
  rmSync(dir, { recursive: true, force: true });
}
