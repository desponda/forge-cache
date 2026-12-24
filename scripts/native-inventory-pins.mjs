// Let a real cursor expire during bounded churn. Metrics only observe the
// parked slot, so the first 410 test runs after idle cleanup was observed.
import assert from 'node:assert/strict';
import { statSync } from 'node:fs';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { ActionResult, blob, digest, withStore } from './lib/native-store.mjs';

process.env.no_grpc_proxy = '127.0.0.1';

const turns = 24;
const marker = blob(Buffer.alloc(4096, 1));
const keys = Array.from({ length: 64 }, (_, i) => digest(Buffer.from('pin-fixture-' + i)));
const changing = digest(Buffer.from('pin-fixture-changing'));
const stable = { stdoutDigest: marker.digest };
const version = i => ({
  ...stable, exitCode: i + 1, executionMetadata: {
    auxiliaryMetadata: [{ typeUrl: 'type.example/PinFixture', value: Buffer.alloc(64 << 10, i + 1) }]
  }
});
const limits = {
  FORGE_INVENTORY_PORT: '0', FORGE_TRACK_OWNERS: undefined, FORGE_PREFILL_SOURCE: undefined,
  FORGE_RETENTION: undefined, FORGE_MIN_FREE_BYTES: undefined,
  FORGE_MAX_BYTES: String(256 << 10), FORGE_MAX_OBJECTS: '128', FORGE_MAX_PARTS: '128'
};
const cursorPath = cursor => '/api/inventory?cursor=' + encodeURIComponent(cursor);
const actionBytes = keys.length * ActionResult.serialize(stable).length + ActionResult.serialize(version(0)).length;

function api(owner) {
  const get = path => fetch('http://' + owner.inventory + path, {
    signal: AbortSignal.timeout(5000), redirect: 'error'
  });
  async function json(path) {
    const response = await get(path);
    assert.equal(response.status, 200, path);
    return response.json();
  }
  return {
    get,
    json,
    async idlePins() {
      const response = await get('/metrics');
      assert.equal(response.status, 200);
      const match = (await response.text()).match(/^forge_cache_inventory_idle_pins ([01])$/m);
      assert.ok(match, 'idle inventory pin gauge missing');
      return Number(match[1]);
    }
  };
}

async function sample(http, dir) {
  const capacity = await http.json('/api/capacity');
  const { size, blocks } = statSync(join(dir, 'index.v1.redb'), { bigint: true });
  assert.equal(capacity.observedFileLengths.indexBytes, String(size));
  assert.equal(capacity.observedStorage.index.allocatedBytes, String(blocks * 512n));
  assert.equal(capacity.charges.actionResultBytes, String(actionBytes));
  assert.equal(capacity.admission.bytes.used, String(marker.data.length + actionBytes));
  return { indexBytes: String(size), indexAllocatedBytes: String(blocks * 512n),
    actionBytes: capacity.charges.actionResultBytes, quota: capacity.admission.bytes };
}

async function verify(owner, last) {
  const normalize = action => ActionResult.deserialize(ActionResult.serialize(action));
  await owner.verify([marker]);
  assert.deepEqual(await owner.get({ actionDigest: keys[0] }), normalize(stable));
  assert.deepEqual(await owner.get({ actionDigest: changing }), normalize(version(last)));
}

await withStore(limits, async ({ dir, serve }) => {
  let cursorBeforeReopen;
  await serve(async owner => {
    await owner.put([marker]);
    for (const actionDigest of keys) await owner.update({ actionDigest, actionResult: stable });
    await owner.update({ actionDigest: changing, actionResult: version(0) });
    const http = api(owner);
    const initial = await sample(http, dir);
    const opened = performance.now();
    const first = await http.json('/api/inventory');
    assert.ok(first.nextCursor);
    assert.equal(await http.idlePins(), 1);

    const pinned = [];
    for (let turn = 1; turn <= turns; turn++) {
      await owner.update({ actionDigest: changing, actionResult: version(turn) });
      pinned.push(await sample(http, dir));
    }
    const second = await http.json(cursorPath(first.nextCursor));
    assert.equal(second.snapshot, first.snapshot);
    assert.deepEqual(second.capacity, first.capacity);
    assert.ok(second.nextCursor);
    assert.equal(await http.idlePins(), 1);
    await verify(owner, turns);

    // No page or capacity requests until the idle slot has been observed
    // empty. Metrics never consume or expire a cursor.
    while (await http.idlePins() !== 0) {
      assert.ok(performance.now() - opened < 34000, 'idle pin did not expire');
      await delay(100);
    }
    const idleReleaseObservedMs = performance.now() - opened;
    assert.ok(idleReleaseObservedMs >= 29800, 'cursor expired early');
    assert.ok(idleReleaseObservedMs < 34000, 'idle pin did not expire within the fixture deadline');
    const afterIdle = await sample(http, dir);
    assert.equal((await http.get(cursorPath(second.nextCursor))).status, 410);

    const unpinned = [];
    for (let turn = turns + 1; turn <= 2 * turns; turn++) {
      await owner.update({ actionDigest: changing, actionResult: version(turn) });
      unpinned.push(await sample(http, dir));
    }
    assert.equal(await http.idlePins(), 0);
    await verify(owner, 2 * turns);
    const fresh = await http.json('/api/inventory');
    assert.ok(fresh.nextCursor);
    cursorBeforeReopen = fresh.nextCursor;
    assert.equal(await http.idlePins(), 1);
    assert.notEqual(fresh.snapshot, first.snapshot);
    console.log(JSON.stringify({ fixture: 'inventory-pin-expiry-v1', idleReleaseObservedMs,
      initial, pinned, afterIdle, unpinned }));
  });
  await serve(async owner => {
    const http = api(owner);
    assert.equal(await http.idlePins(), 0);
    assert.equal((await http.get(cursorPath(cursorBeforeReopen))).status, 410);
    await verify(owner, 2 * turns);
    const fresh = await http.json('/api/inventory');
    assert.ok(fresh.nextCursor);
    assert.notEqual(fresh.nextCursor, cursorBeforeReopen);
    const next = await http.json(cursorPath(fresh.nextCursor));
    assert.equal(next.snapshot, fresh.snapshot);
    assert.deepEqual(next.capacity, fresh.capacity);
    console.log(JSON.stringify({ fixture: 'inventory-pin-expiry-v1', reopened: await sample(http, dir),
      staleCursorRejected: true }));
  });
});
