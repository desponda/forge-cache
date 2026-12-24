import test from 'node:test';
import assert from 'node:assert/strict';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import { Store, digest } from '../src/store.mjs';
import { startGrpc, api, bytestream } from '../src/grpc.mjs';

const { OK, INVALID_ARGUMENT, NOT_FOUND, OUT_OF_RANGE } = grpc.status;
const data = Buffer.from('0123456789');
const id = { hash: digest(data), sizeBytes: String(data.length) };
const missing = { ...id, hash: digest(Buffer.from('9876543210')) };
const deadline = () => ({ deadline: Date.now() + 5000 });

async function client(t, Service) {
  const store = new Store(':memory:');
  const { server, port } = await startGrpc(store, 0);
  const rpc = new Service('127.0.0.1:' + port, grpc.credentials.createInsecure());
  t.after(() => { rpc.close(); server.forceShutdown(); store.close(); });
  return rpc;
}

test('CAS batches report status per digest, including invalid writes and misses', async t => {
  const cas = await client(t, api.ContentAddressableStorage);
  const update = promisify(cas.batchUpdateBlobs.bind(cas));
  const read = promisify(cas.batchReadBlobs.bind(cas));
  const results = await update({ requests: [id, missing].map(digest => ({ digest, data })) }, deadline());
  const statuses = batch => Object.fromEntries(batch.responses.map(r => [r.digest.hash, r.status.code]));
  assert.deepEqual(statuses(results), { [id.hash]: OK, [missing.hash]: INVALID_ARGUMENT });
  const batch = await read({ digests: [missing, id] }, deadline());
  assert.deepEqual(statuses(batch), { [id.hash]: OK, [missing.hash]: NOT_FOUND });
  assert.deepEqual(batch.responses.find(r => r.digest.hash === id.hash).data, data);
});

test('ByteStream validates offsets and digest, commits split writes and serves ranges', async t => {
  const bs = await client(t, bytestream.ByteStream);
  const path = d => 'blobs/' + d.hash + '/' + d.sizeBytes;
  const upload = (d, offset) => new Promise((resolve, reject) => {
    const stream = bs.write(deadline(), (err, reply) => err ? reject(err) : resolve(reply));
    const resourceName = 'uploads/' + crypto.randomUUID() + '/' + path(d);
    stream.write({ resourceName, writeOffset: 0, data: data.subarray(0, 4) });
    stream.end({ writeOffset: offset, data: data.subarray(4), finishWrite: true });
  });
  await assert.rejects(upload(id, 5), err => [INVALID_ARGUMENT, OUT_OF_RANGE].includes(err.code));
  await assert.rejects(upload(missing, 4), { code: INVALID_ARGUMENT });
  assert.equal((await upload(id, 4)).committedSize, id.sizeBytes);
  const parts = [];
  const range = bs.read({ resourceName: path(id), readOffset: 3, readLimit: 5 }, deadline());
  for await (const part of range) parts.push(part.data);
  assert.deepEqual(Buffer.concat(parts), data.subarray(3, 8));
});

test('ActionCache distinguishes cache misses from unsupported instances', async t => {
  const ac = await client(t, api.ActionCache);
  const get = promisify(ac.getActionResult.bind(ac));
  await assert.rejects(get({ actionDigest: id }, deadline()), { code: NOT_FOUND });
  await assert.rejects(get({ instanceName: 'foreign', actionDigest: id }, deadline()), { code: INVALID_ARGUMENT });
});

test('invalid digest cannot abort a valid sibling in a read batch', async t=>{
  const cas=await client(t,api.ContentAddressableStorage);
  const read=promisify(cas.batchReadBlobs.bind(cas));
  const {responses}=await read({digests:[{hash:'invalid',sizeBytes:'1'},missing]},deadline());
  assert.deepEqual(responses.map(r=>r.status.code),[INVALID_ARGUMENT,NOT_FOUND]);
});

test('action hits require available output files, logs and verified directories', async t=>{
  const ac=await client(t,api.ActionCache);
  const update=promisify(ac.updateActionResult.bind(ac));
  const get=promisify(ac.getActionResult.bind(ac));
  const key={actionDigest:id};
  for(const actionResult of [
    {outputFiles:[{path:'out',digest:missing}]},
    {stdoutDigest:missing}, {stderrDigest:missing},
    {outputDirectories:[{path:'folder',treeDigest:missing}]}
  ]) {
    await update({...key,actionResult},deadline());
    await assert.rejects(get(key,deadline()),{code:NOT_FOUND});
  }
  await update({...key,actionResult:{exitCode:0}},deadline());
  assert.equal((await get(key,deadline())).exitCode,0);
});
