import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import { api } from '../src/grpc.mjs';

const port = Number(process.argv[2]);
assert.ok(process.argv.length === 3 && Number.isInteger(port) && port > 0 && port <= 65535,
  'Usage: node tools/compare.mjs PORT');

const seed = 42, bytes = 60 * 1024;
let state = seed;
const sha = data => createHash('sha256').update(data).digest('hex');
const blobs = Array.from({length:112}, () => {
  const data = Buffer.alloc(bytes);
  for (let i=0; i<bytes; i++) {
    state = (Math.imul(state,1664525) + 1013904223) >>> 0;
    data[i] = state >>> 24;
  }
  return {data, digest:{hash:sha(data), sizeBytes:String(bytes)}};
});

const cas = new api.ContentAddressableStorage('127.0.0.1:'+port,
  grpc.credentials.createInsecure(), {'grpc.enable_retries':0});
const update = promisify(cas.batchUpdateBlobs.bind(cas));
const read = promisify(cas.batchReadBlobs.bind(cas));
const trace = createHash('sha256');
const phases = {};

async function request(phase, index, put=false) {
  const {digest,data} = blobs[index];
  const rpc = put ? update : read;
  const body = put ? {requests:[{digest,data}]} : {digests:[digest]};
  trace.update(JSON.stringify([phase, put ? 'put' : 'get', digest.hash, bytes]));
  const stats = phases[phase] ??= {samples:[], hits:0, misses:0};
  const start = performance.now();
  const {responses} = await rpc(body, {deadline:Date.now()+5000});
  stats.samples.push(performance.now()-start);
  assert.equal(responses.length,1);
  const item = responses[0];
  const label = phase+' blob '+index;
  assert.deepEqual(item.digest,digest,label);
  // Buildbarn serializes status.Convert(nil).Proto() as an absent OK status.
  const code = item.status == null ? grpc.status.OK : item.status.code;
  if (!put && code === grpc.status.NOT_FOUND) {
    assert.equal(item.data.length,0,label);
    assert.ok(phase==='hot' || phase==='scan',label+' missing during setup or after upload');
    stats.misses++;
    return;
  }
  assert.equal(code,grpc.status.OK,label+' '+(item.status?.message ?? ''));
  if (!put) {
    assert.equal(item.compressor,0,label);
    assert.equal(item.data.length,bytes,label);
    assert.equal(sha(item.data),digest.hash,label);
    assert.ok(item.data.equals(data),label);
    stats.hits++;
  }
}

try {
  for (let i=0; i<12; i++) await request('warmPut',i,true);
  await request('prime',0);
  await request('prime',1);
  for (let i=12; i<blobs.length; i++) {
    await request('coldPut',i,true);
    await request('hot',0);
    await request('hot',1);
    await request('fresh',i);
  }
  // Probing can itself change retention. This is an ordered scan, not a snapshot.
  for (let i=0; i<blobs.length; i++) await request('scan',i);
  for (const [name, {samples,hits,misses}] of Object.entries(phases)) {
    samples.sort((a,b)=>a-b);
    const n = samples.length;
    const quantile = p => +samples[Math.ceil(p*n)-1].toFixed(4);
    phases[name] = {n, hits, misses, p50Ms:quantile(.5), p95Ms:quantile(.95),
      p99Ms:quantile(.99), insufficient:n<100};
  }
  const requestHash = trace.digest('hex');
  assert.equal(requestHash,'7ba5b09724e9f7c46d6dfdf1c1f9fc093baa60a16b1bd6cfcd142136de832602');
  console.log(JSON.stringify({version:1,seed,bytes,requestHash,phases}));
} finally {
  cas.close();
}
