// Linux EFBIG injection. Only the disposable server has its file size limited.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import grpc from '@grpc/grpc-js';
import { blob, withStore } from './lib/native-store.mjs';

assert.equal(process.platform, 'linux');
const { INTERNAL, RESOURCE_EXHAUSTED } = grpc.status;
const block = 256 * 1024;
// Distinct constant runs cut at the CDC maximum. The file limit splits the
// second of four new chunks after a previously acknowledged 3 MiB prefix.
const prefix = blob(Buffer.concat(Array.from({ length: 12 }, (_, i) => Buffer.alloc(block, i + 1))));
const pending = Array.from({ length: 4 }, (_, i) => blob(Buffer.alloc(block, i + 13)));
const marker = blob(Buffer.from('probe'));
const shared = blob(prefix.data.subarray(0, block));
const partial = Buffer.concat([prefix.data, pending[0].data, pending[1].data.subarray(0, block / 2)]);
const limits = {
  FORGE_MAX_BYTES: String(16 * block + 1024),
  FORGE_MAX_OBJECTS: '8',
  FORGE_MAX_PARTS: '32'
};
// Ignore SIGXFSZ in the child so a short write is followed by EFBIG.
const wrapper = ['prlimit', '--fsize=' + partial.length, '--', 'bash', '-c',
  'trap "" XFSZ; exec "$@"', 'fsize'];

await withStore(limits, async ({ dir, serve, maintenance }) => {
  const payload = () => readFileSync(join(dir, 'payload.v1.seg'));
  async function beforeTrim(verify) {
    await verify([prefix]);
    await verify([], [...pending, marker, shared]);
    assert.ok(payload().equals(partial));
  }

  await serve(async ({ put, verify }) => {
    await put([prefix]);
    await verify([prefix]);
    assert.ok(payload().equals(prefix.data));
    await assert.rejects(put(pending), { code: INTERNAL });
    // This manifest needs no new segment writes. It must still be rejected.
    await assert.rejects(put([shared]), { code: INTERNAL });
    await assert.rejects(put([marker]), { code: INTERNAL });
    await beforeTrim(verify);
  }, wrapper);

  await serve(async ({ put, verify }) => {
    await beforeTrim(verify);
    // The uncommitted suffix must still consume capacity after reopening.
    const combined = blob(Buffer.concat(pending.map(item => item.data)));
    await put([combined], RESOURCE_EXHAUSTED);
    await verify([], [combined]);
    await beforeTrim(verify);
  });

  for (const expected of [partial.length - prefix.data.length, 0]) {
    assert.equal(await maintenance('trim'), 'reclaimed_bytes=' + expected + '\n');
    assert.ok(payload().equals(prefix.data));
  }
  await serve(async ({ put, verify }) => {
    await verify([prefix]);
    await verify([], [...pending, marker, shared]);
    await put([shared]);
    await put(pending);
    await verify(pending);
    await verify([prefix]);
  });
  await serve(async ({ verify }) => {
    await verify([prefix]);
    await verify([...pending, shared], [marker]);
    assert.ok(payload().equals(Buffer.concat([prefix, ...pending].map(item => item.data))));
  });
});
console.log('Short payload write, unpublished tail accounting, trim and retry passed');

// Restrict only the running child after the previous revision is acknowledged.
// Inline action replacement writes the index without touching the segment.
await withStore(limits, async ({ serve }) => {
  const request = { actionDigest: marker.digest };
  const result = exitCode => ({ ...request, actionResult: { exitCode, stdoutDigest: prefix.digest } });
  await serve(async ({ pid, put, update }) => {
    await put([prefix]);
    await update(result(1));
    execFileSync('prlimit', ['--pid', String(pid), '--fsize=0:0']);
    await assert.rejects(update(result(2)), err =>
      [INTERNAL, grpc.status.UNAVAILABLE, grpc.status.CANCELLED].includes(err.code));
  }, ['bash', '-c', 'trap "" XFSZ; exec "$@"', 'index'], /uncertain index commit, restart required/);
  await serve(async ({ verify, get, update }) => {
    await verify([prefix]);
    assert.equal((await get(request)).exitCode, 1);
    assert.equal((await update(result(2))).exitCode, 2);
  });
});
console.log('Index writeback failure, server exit and retry passed');
