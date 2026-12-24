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

const defs = loader.loadSync('build/bazel/remote/execution/v2/remote_execution.proto', {
  includeDirs: [fileURLToPath(new URL('../../proto/', import.meta.url))], longs: String, defaults: true
});
const { ContentAddressableStorage, ActionCache, ActionResult } =
  grpc.loadPackageDefinition(defs).build.bazel.remote.execution.v2;
const { OK, NOT_FOUND } = grpc.status;
export const digest = data => ({
  hash: createHash('sha256').update(data).digest('hex'), sizeBytes: String(data.length)
});
export const blob = data => ({ data, digest: digest(data) });
export { ActionResult };

export async function withStore(limits, run) {
  assert.equal(process.argv.length, 3, 'Expected a path to forge-service');
  const binary = resolve(process.argv[2]);
  const env = { ...process.env, ...limits };
  const dir = mkdtempSync(join(tmpdir(), 'forge-store-'));
  const serve = (work, wrapper = [], failure) =>
    runServer([...wrapper, binary, dir, '0'], dir, env, work, failure);
  async function maintenance(operation, ...args) {
    const { stdout } = await promisify(execFile)(binary, ['maintenance', operation, dir, ...args],
      { cwd: dir, env, timeout: 10000, killSignal: 'SIGKILL' });
    return stdout;
  }
  try {
    const frontend = (ownerPort, work) =>
      runServer([binary, 'frontend', ownerPort, '0'], dir, {
        PATH: process.env.PATH, FORGE_SHARE_READS: process.env.FORGE_SHARE_READS
      }, work);
    await run({ dir, serve, maintenance, frontend });
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

async function runServer([program, ...args], dir, env, work, failure) {
  const child = spawn(program, args, { cwd: dir, env, stdio: ['ignore', 'pipe', failure ? 'pipe' : 'inherit'] });
  let stderr = '';
  child.stderr?.on('data', chunk => { stderr = (stderr + chunk).slice(-4096); });
  const exited = once(child, 'exit');
  const onceClosed = failure ? once(child, 'close') : null;
  const lines = createInterface({ input: child.stdout });
  const stop = () => { if (child.pid) child.kill('SIGKILL'); };
  for (const event of ['exit', 'SIGTERM', 'SIGINT']) process.on(event, stop);
  let cas, ac;
  try {
    const [line] = await Promise.race([
      once(lines, 'line', { signal: AbortSignal.timeout(10000) }),
      exited.then(() => { throw Error('server exited before listening'); })
    ]);
    const [address, inventory] = line.split(' inventory=');
    if (env.FORGE_INVENTORY_PORT) assert.match(inventory, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
    else assert.equal(inventory, undefined);
    assert.match(address, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
    const connect = Service => new Service(address, grpc.credentials.createInsecure(),
      { 'grpc.enable_retries': 0 });
    cas = connect(ContentAddressableStorage);
    ac = connect(ActionCache);
    const rpc = (client, method) => body => promisify(client[method].bind(client))(
      { digestFunction: 1, ...body }, { deadline: Date.now() + 10000 });
    async function put(requests, expected = OK) {
      const { responses } = await rpc(cas, 'batchUpdateBlobs')({ requests });
      assert.equal(responses.length, requests.length);
      for (const [i, response] of responses.entries()) {
        assert.deepEqual(response.digest, requests[i].digest);
        assert.equal(response.status?.code ?? OK, expected);
      }
    }
    async function verify(hits, misses = []) {
      const files = [...hits, ...misses];
      const digests = files.map(item => item.digest);
      const { missingBlobDigests } = await rpc(cas, 'findMissingBlobs')({ blobDigests: digests });
      assert.deepEqual(missingBlobDigests, misses.map(item => item.digest));
      const { responses } = await rpc(cas, 'batchReadBlobs')({ digests });
      assert.equal(responses.length, files.length);
      for (const [i, response] of responses.entries()) {
        const hit = i < hits.length;
        assert.deepEqual(response.digest, files[i].digest);
        assert.equal(response.status?.code ?? OK, hit ? OK : NOT_FOUND);
        assert.equal(response.compressor, 0);
        assert.ok(response.data.equals(hit ? files[i].data : Buffer.alloc(0)));
      }
    }
    await work({ pid: child.pid, port: address.split(':')[1], inventory, put, verify,
      read: rpc(cas, 'batchReadBlobs'), batchUpdate: rpc(cas, 'batchUpdateBlobs'), get: rpc(ac, 'getActionResult'), update: rpc(ac, 'updateActionResult') });
    if (failure) {
      const [code, signal] = await Promise.race([
        onceClosed,
        once(AbortSignal.timeout(5000), 'abort').then(() => { throw Error('server stayed up after commit error'); })
      ]);
      assert.equal(signal, null);
      assert.equal(code, 1);
      assert.match(stderr, failure);
      return;
    }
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
