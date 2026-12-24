import assert from 'node:assert/strict';
import { readFileSync, renameSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { join } from 'node:path';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { blob, digest, withStore } from './lib/native-store.mjs';

process.env.no_grpc_proxy = '127.0.0.1';
const { INTERNAL, NOT_FOUND, RESOURCE_EXHAUSTED } = grpc.status;
const defs = loader.loadSync('google/bytestream/bytestream.proto', {
  includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String
});
const { ByteStream } = grpc.loadPackageDefinition(defs).google.bytestream;
const block = 4096;
const [first, second, incoming] = [1, 2, 3].map(n => blob(Buffer.alloc(block, n)));
const actionDigest = digest(Buffer.from('space-fixture'));
const newAction = digest(Buffer.from('new-action'));
const segment = 'payload.v1.seg';
const index = 'index.v1.redb';
const maximum = String((1n << 64n) - 1n);
const linux = process.platform === 'linux';

function writeStream(client, item) {
  return new Promise((resolve, reject) => {
    const stream = client.write({ deadline: Date.now() + 5000 }, (error, reply) =>
      error ? reject(error) : resolve(reply));
    stream.end({
      resourceName: `uploads/space-test/blobs/${item.digest.hash}/${item.digest.sizeBytes}`,
      data: item.data,
      finishWrite: true
    });
  });
}

for (const policy of ['off', 'fifo']) {
  await withStore({
    FORGE_MIN_FREE_BYTES: undefined,
    FORGE_MAX_BYTES: String((policy === 'fifo' ? 2 : 4) * block + 2),
    FORGE_MAX_OBJECTS: '16',
    FORGE_MAX_PARTS: '16',
    FORGE_INVENTORY_PORT: undefined,
    FORGE_TRACK_OWNERS: undefined,
    FORGE_RETENTION: policy,
    FORGE_PREFILL_SOURCE: undefined
  }, async ({ dir, serve }) => {
    await serve(async ({ put, update }) => {
      await put([first, second]);
      await update({ actionDigest, actionResult: { exitCode: 1 } });
    });
    const bytes = readFileSync(join(dir, segment));

    const refusal = linux ? RESOURCE_EXHAUSTED : INTERNAL;
    await serve(async ({ port, batchUpdate, update, get, verify }) => {
      const client = new ByteStream('127.0.0.1:' + port, grpc.credentials.createInsecure());
      try {
        await verify([first, second], [incoming]);
        assert.equal((await get({ actionDigest })).exitCode, 1);
        await assert.rejects(batchUpdate({ requests: [incoming] }), { code: refusal });
        await assert.rejects(writeStream(client, incoming), { code: refusal });
        await assert.rejects(update({ actionDigest, actionResult: { exitCode: 2 } }), { code: refusal });
        await assert.rejects(update({ actionDigest: newAction, actionResult: {} }), { code: refusal });
        assert.equal((await update({ actionDigest, actionResult: { exitCode: 1 } })).exitCode, 1);
        await assert.rejects(get({ actionDigest: newAction }), { code: NOT_FOUND });
        await verify([first, second], [incoming]);
        assert.equal((await get({ actionDigest })).exitCode, 1);
        assert.deepEqual(readFileSync(join(dir, segment)), bytes);
      } finally {
        client.close();
      }
    }, ['env', 'FORGE_MIN_FREE_BYTES=' + maximum]);

    await serve(async ({ batchUpdate, update, get, verify }) => {
      const path = join(dir, index);
      const parked = path + '.parked';
      // The live owner still has the inode. Only the location used to query
      // its filesystem is unavailable, so seeded reads should still succeed.
      renameSync(path, parked);
      try {
        await verify([first, second], [incoming]);
        await assert.rejects(batchUpdate({ requests: [incoming] }), { code: INTERNAL });
        await assert.rejects(update({ actionDigest, actionResult: { exitCode: 2 } }),
          { code: INTERNAL });
      } finally {
        renameSync(parked, path);
      }
      assert.equal((await get({ actionDigest })).exitCode, 1);
      if (linux) {
        await update({ actionDigest, actionResult: { exitCode: 2 } });
        assert.equal((await get({ actionDigest })).exitCode, 2);
      }
      assert.deepEqual(readFileSync(join(dir, segment)), bytes);
    }, ['env', 'FORGE_MIN_FREE_BYTES=1']);

    await serve(async ({ put, verify }) => {
      await put([incoming]);
      await verify(policy === 'off' ? [first, second, incoming] : [incoming]);
    }, ['env', 'FORGE_MIN_FREE_BYTES=0']);
  });
}

console.log(`Native owner reserve passed ${linux ? 'low-space and query-error' : 'unsupported-query'} checks, seeded reads, default and recovery`);
