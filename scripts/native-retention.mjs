// Loopback owner only. Distinct single-block blobs make victim choices observable.
import assert from 'node:assert/strict';
import { readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { ActionResult, blob, digest, withStore } from './lib/native-store.mjs';

process.env.no_grpc_proxy = '127.0.0.1';
const services = grpc.loadPackageDefinition(loader.loadSync([
  'build/bazel/remote/execution/v2/remote_execution.proto', 'google/bytestream/bytestream.proto'
], { includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true }));
const { ByteStream } = services.google.bytestream;
const { ContentAddressableStorage } = services.build.bazel.remote.execution.v2;
const { OK, NOT_FOUND, RESOURCE_EXHAUSTED, INVALID_ARGUMENT } = grpc.status;
const block = 4096;
const [a, b, c, d, e] = [1, 2, 3, 4, 5].map(i => blob(Buffer.alloc(block, i)));
const deadline = () => ({ deadline: Date.now() + 10000 });
const resource = item => 'blobs/' + item.digest.hash + '/' + item.digest.sizeBytes;

function limits(policy, capacity = 2 * block) {
  return {
    FORGE_RETENTION: policy, FORGE_MAX_BYTES: String(capacity),
    FORGE_MAX_OBJECTS: '16', FORGE_MAX_PARTS: '16',
    FORGE_INVENTORY_PORT: undefined, FORGE_TRACK_OWNERS: undefined
  };
}

function connect(Service, port) {
  return new Service('127.0.0.1:' + port, grpc.credentials.createInsecure(), { 'grpc.enable_retries': 0 });
}

async function streamRead(bs, item) {
  const parts = [];
  for await (const frame of bs.read({ resourceName: resource(item) }, deadline())) parts.push(frame.data);
  assert.deepEqual(Buffer.concat(parts), item.data);
}

async function streamWrite(bs, item) {
  const reply = await new Promise((resolve, reject) => {
    const stream = bs.write(deadline(), (error, result) => error ? reject(error) : resolve(result));
    const resourceName = 'uploads/' + randomUUID() + '/' + resource(item);
    stream.end({ resourceName, data: item.data, finishWrite: true });
  });
  assert.equal(reply.committedSize, item.digest.sizeBytes);
}

// Read only A before the deciding write. Under second chance this protects A
// once. FIFO evicts A even after a successful read. An unset policy rejects C.
for (const [policy, readStream] of [
  [undefined, false], ['fifo', true], ['second-chance', false], ['second-chance', true]
]) {
  await withStore(limits(policy), async ({ serve }) => {
    const hits = !policy ? [a, b] : policy === 'fifo' ? [b, c] : [a, c];
    const miss = !policy ? c : policy === 'fifo' ? a : b;
    await serve(async ({ port, put, read, verify }) => {
      const bs = connect(ByteStream, port);
      try {
        await put([a]);
        await put([b]);
        if (readStream) await streamRead(bs, a);
        else {
          const { responses } = await read({ digests: [a.digest] });
          assert.equal(responses.length, 1);
          assert.equal(responses[0].status?.code ?? OK, OK);
          assert.deepEqual(responses[0].digest, a.digest);
          assert.deepEqual(responses[0].data, a.data);
        }
        if (!policy) {
          await put([c], RESOURCE_EXHAUSTED);
          await assert.rejects(streamWrite(bs, c), { code: RESOURCE_EXHAUSTED });
        } else if (readStream) await put([c]);
        else await streamWrite(bs, c);
        await verify(hits, [miss]);
        await assert.rejects(streamRead(bs, miss), { code: NOT_FOUND });
      } finally {
        bs.close();
      }
    });
    await serve(({ verify }) => verify(hits, [miss]));
  });
}

async function metrics(inventory, expected) {
  const response = await fetch('http://' + inventory + '/metrics', { signal: AbortSignal.timeout(5000) });
  assert.equal(response.status, 200);
  const lines = (await response.text()).split('\n').filter(line => line.startsWith('forge_cache_retention_'));
  const [stored, tail, gap, full, invalid, inspections, candidates, rotations] = expected;
  const outcomes = Object.entries({ stored, tail, gap, full, invalid }).map(([name, n]) =>
    `forge_cache_retention_items_total{outcome="${name}"} ${n}`);
  assert.deepEqual(lines.sort(), [
    ...outcomes,
    'forge_cache_retention_inspections_total ' + inspections,
    'forge_cache_retention_candidates_total ' + candidates,
    'forge_cache_retention_rotations_total ' + rotations
  ].sort());
}

// The initial pass cannot evict a success from this batch. In the second
// batch A succeeds after C encounters pressure, so B must be the victim.
// E could fit a second replacement, but only C gets a retry.
await withStore({ ...limits('fifo', 3 * block), FORGE_INVENTORY_PORT: '0' }, async ({ serve }) => {
  await serve(async ({ port, verify, inventory }) => {
    const cas = connect(ContentAddressableStorage, port);
    const update = promisify(cas.batchUpdateBlobs.bind(cas));
    async function batch(requests, expected) {
      const { responses } = await update({ digestFunction: 1, requests }, deadline());
      assert.deepEqual(responses.map(r => r.digest), requests.map(r => r.digest));
      assert.deepEqual(responses.map(r => r.status?.code ?? OK), expected);
    }
    try {
      await batch([a, b, d, c], [OK, OK, OK, RESOURCE_EXHAUSTED]);
      await verify([a, b, d], [c]);
      await batch([{ digest: d.digest, data: e.data }, c, a, e],
        [INVALID_ARGUMENT, OK, OK, RESOURCE_EXHAUSTED]);
      await verify([a, c, d], [b, e]);
      await metrics(inventory, [4, 0, 1, 2, 1, 2, 1, 0]);
    } finally {
      cas.close();
    }
  });
  await serve(async ({ verify, inventory }) => {
    await verify([a, c, d], [b, e]);
    await metrics(inventory, Array(8).fill(0));
  });
});

// Reserve space for the encoded action. Only B can be evicted, then both
// remaining blobs are protected across a restart by a replacement result.
const actionDigest = digest(Buffer.from('compile'));
const one = { outputFiles: [{ path: 'out.o', digest: a.digest }] };
const both = { ...one, stdoutDigest: c.digest };
const encoded = ActionResult.serialize(both);
await withStore(limits('fifo', 2 * block + encoded.length), async ({ serve }) => {
  await serve(async ({ put, update, get, verify }) => {
    await put([a, b]);
    await update({ actionDigest, actionResult: one });
    await put([c]);
    await verify([a, c], [b]);
    assert.deepEqual((await get({ actionDigest })).outputFiles[0].digest, a.digest);
    await update({ actionDigest, actionResult: both });
  });
  await serve(async ({ put, verify, get }) => {
    await put([d], RESOURCE_EXHAUSTED);
    await verify([a, c], [b, d]);
    assert.deepEqual(await get({ actionDigest }), ActionResult.deserialize(encoded));
  });
});
// Two stateless frontends observe one popularity bit and one current index.
await withStore(limits('second-chance'), async ({ serve, frontend }) => {
  await serve(owner => frontend(owner.port, left => frontend(owner.port, async right => {
    await left.put([a, b]);
    await right.verify([a]);
    await left.put([c]);
    for (const client of [left, right, owner]) await client.verify([a, c], [b]);
  })));
});

// A failed victim check fences further mutation even though no index commit
// started. The owner must stop serving. Restore the disposable fixture and
// reopen to prove the refused replacement never displaced the original blob.
await withStore(limits('fifo', block), async ({ dir, serve }) => {
  const path = join(dir, 'payload.v1.seg');
  const abort = new Set([grpc.status.UNAVAILABLE, grpc.status.DATA_LOSS, grpc.status.CANCELLED]);
  // Fencing drops the transport immediately. grpc-js can surface HTTP/2
  // NO_ERROR before status trailers. Never accept a generic INTERNAL error.
  const fenced = error => abort.has(error.code) || (
    error.code === grpc.status.INTERNAL &&
    error.details === 'Received RST_STREAM with code 0 (Call ended without gRPC status)'
  );
  assert.equal(fenced({ code: grpc.status.INTERNAL, details: 'storage failure' }), false);
  await serve(async ({ put }) => {
    await put([a]);
    assert.deepEqual(readFileSync(path), a.data);
    writeFileSync(path, b.data, { flag: 'r+' });
    await assert.rejects(put([c]), fenced);
  }, [], /retention state unavailable, restart required/);
  assert.deepEqual(readFileSync(path), b.data);
  writeFileSync(path, a.data, { flag: 'r+' });
  await serve(({ verify }) => verify([a], [c]));
});
console.log('Owner retention passed batch, ByteStream, action protection and restart checks');
