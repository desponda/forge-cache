// Verify offline eviction at the REAPI boundary, including after a CAS refill.
import assert from 'node:assert/strict';
import { appendFileSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import grpc from '@grpc/grpc-js';
import { ActionResult, blob, digest, withStore } from './lib/native-store.mjs';

const retained = blob(Buffer.alloc(256 * 1024, 7));
const victim = blob(Buffer.concat([retained.data, Buffer.from('exclusive suffix')]));
const files = [retained, victim];
// Measure the supplied fields before the JS decoder materializes proto defaults.
const sizes = new Map();
function action(name, result) {
  const encoded = ActionResult.serialize(result);
  const request = { actionDigest: digest(Buffer.from(name)), actionResult: ActionResult.deserialize(encoded) };
  sizes.set(request, encoded.length);
  return request;
}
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

async function verifyActions(get, invalidated) {
  for (const action of actions) {
    const reply = get({ actionDigest: action.actionDigest });
    if (invalidated && action !== retainedAction) await assert.rejects(reply, { code: grpc.status.NOT_FOUND });
    else assert.deepEqual(await reply, action.actionResult);
  }
}

await withStore({}, async ({ dir, serve, maintenance }) => {
  const segment = join(dir, 'payload.v1.seg');
  const preview = item => maintenance('preview', item.digest.hash);
  const evict = () => maintenance('evict', victim.digest.hash);
  await serve(async ({ put, update, verify, get }) => {
    await put(files);
    for (const action of actions) assert.deepEqual(await update(action), action.actionResult);
    await assert.rejects(preview(victim), { code: 1 });
    await assert.rejects(evict(), { code: 1 });
    await verify(files);
    await verifyActions(get, false);
  });
  const invalidatedBytes = actions.slice(1).reduce((n, item) => n + sizes.get(item), 0);
  assert.equal(await preview(retained),
    'found=1 parts=1 exclusive_chunks=0 exclusive_bytes=0 invalidations=1 ' +
    `action_bytes=${sizes.get(retainedAction)} reclaimable_bytes=0\n`);
  assert.equal(await preview(victim),
    'found=1 parts=2 exclusive_chunks=1 exclusive_bytes=16 invalidations=3 ' +
    `action_bytes=${invalidatedBytes} reclaimable_bytes=16\n`);
  assert.ok(readFileSync(segment).equals(victim.data));
  await serve(async ({ verify, get }) => {
    await verify(files);
    await verifyActions(get, false);
  });
  assert.equal(await evict(), 'evicted=1 invalidations=3 reclaimed_bytes=16\n');
  assert.equal(await preview(victim), 'found=0\n');
  assert.equal(await evict(), 'evicted=0 invalidations=0 reclaimed_bytes=0\n');
  await serve(async ({ put, verify, get }) => {
    await verify([retained], [victim]);
    await verifyActions(get, true);
    await put([victim]);
    // An output existence check alone would now expose a stale result.
    await verify(files);
    await verifyActions(get, true);
  });
  await serve(async ({ verify, get }) => {
    await verify(files);
    await verifyActions(get, true);
  });

  // A charged unpublished suffix is reclaimable but has no manifest owner.
  const orphan = Buffer.from('orphan');
  appendFileSync(segment, orphan);
  assert.equal(await preview(victim),
    'found=1 parts=2 exclusive_chunks=1 exclusive_bytes=16 invalidations=0 ' +
    'action_bytes=0 reclaimable_bytes=22\n');
  assert.ok(readFileSync(segment).equals(Buffer.concat([victim.data, orphan])));
  assert.equal(await evict(), 'evicted=1 invalidations=0 reclaimed_bytes=22\n');
  assert.ok(readFileSync(segment).equals(retained.data));
});
console.log('Offline eviction, shared CAS bytes and selective action invalidation passed');
