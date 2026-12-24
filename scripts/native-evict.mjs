// Verify offline eviction at the REAPI boundary, including after a CAS refill.
import assert from 'node:assert/strict';
import grpc from '@grpc/grpc-js';
import { ActionResult, blob, digest, withStore } from './lib/native-store.mjs';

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

async function verifyActions(get, invalidated) {
  for (const action of actions) {
    const reply = get({ actionDigest: action.actionDigest });
    if (invalidated && action !== retainedAction) await assert.rejects(reply, { code: grpc.status.NOT_FOUND });
    else assert.deepEqual(await reply, action.actionResult);
  }
}

await withStore({}, async ({ serve, maintenance }) => {
  const evict = () => maintenance('evict', victim.digest.hash);
  await serve(async ({ put, update, verify, get }) => {
    await put(files);
    for (const action of actions) assert.deepEqual(await update(action), action.actionResult);
    await assert.rejects(evict(), { code: 1 });
    await verify(files);
    await verifyActions(get, false);
  });
  assert.equal(await evict(), 'evicted=1 invalidations=3 reclaimed_bytes=16\n');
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
});
console.log('Offline eviction, shared CAS bytes and selective action invalidation passed');
