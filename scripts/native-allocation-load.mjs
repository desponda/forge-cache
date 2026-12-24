// Short paired owner workload. JSON lines separate live accounting from
// file observations made after the owner exits or during offline maintenance.
import assert from 'node:assert/strict';
import { statSync } from 'node:fs';
import { join } from 'node:path';
import { ActionResult, blob, digest, withStore } from './lib/native-store.mjs';

process.env.no_grpc_proxy = '127.0.0.1';

const workload = 'owner-allocation-v1';
const cycles = 16;
const observationWindow = 8;
const block = 4096;
const hot = blob(Buffer.alloc(block, 1));
const cold = Array.from({ length: cycles + 1 }, (_, i) => blob(Buffer.alloc(block, i + 2)));
const staticKeys = Array.from({ length: 33 }, (_, i) => digest(Buffer.from('stable-action-' + i)));
const changingKey = digest(Buffer.from('changing-action'));
const staticResult = { outputFiles: [{ path: 'output.bin', digest: hot.digest }] };
const staticEncoded = ActionResult.serialize(staticResult);
const actionVersions = Array.from({ length: cycles + 1 }, (_, i) => ({
  ...staticResult,
  exitCode: i + 1,
  executionMetadata: {
    worker: 'allocation-fixture',
    auxiliaryMetadata: [{
      typeUrl: 'type.example/AllocationFixture',
      value: Buffer.alloc(16 << 10, i + 1),
    }],
  },
}));
const encodedVersions = actionVersions.map(result => ActionResult.serialize(result));
const actionBytes = staticKeys.length * staticEncoded.length + encodedVersions[0].length;
const actions = staticKeys.length + 1;
const byteLimit = 2 * block + actionBytes;
const objectLimit = 64;
const partLimit = 64;
const limits = {
  FORGE_INVENTORY_PORT: '0',
  FORGE_MAX_BYTES: String(byteLimit),
  FORGE_MAX_OBJECTS: String(objectLimit),
  FORGE_MAX_PARTS: String(partLimit),
  FORGE_RETENTION: 'fifo',
  FORGE_TRACK_OWNERS: undefined,
  FORGE_MIN_FREE_BYTES: undefined,
  FORGE_PREFILL_SOURCE: undefined,
};
assert.ok(encodedVersions.every(encoded => encoded.length === encodedVersions[0].length));

const files = [
  ['segment', 'payload.v1.seg'],
  ['index', 'index.v1.redb'],
];

function fileStats(dir) {
  return Object.fromEntries(files.map(([name, file]) => {
    const { size, blocks } = statSync(join(dir, file), { bigint: true });
    return [name, { apparentBytes: String(size), allocatedBytes: String(blocks * 512n) }];
  }));
}

const allocatedTotal = stats => String(BigInt(stats.segment.allocatedBytes) + BigInt(stats.index.allocatedBytes));

function quota(limit, used) {
  return { limit: String(limit), used: String(used), remaining: String(limit - used) };
}

async function request(address, path) {
  const response = await fetch('http://' + address + path, {
    signal: AbortSignal.timeout(5000), redirect: 'error',
  });
  assert.equal(response.status, 200, path);
  return response;
}

async function sample(owner, dir, casObjects) {
  const capacity = await (await request(owner.inventory, '/api/capacity')).json();
  const { admission, counts, charges, observedFileLengths, observedStorage } = capacity;
  assert.deepEqual(admission, {
    bytes: quota(byteLimit, casObjects * block + actionBytes),
    objects: quota(objectLimit, casObjects + actions),
    parts: quota(partLimit, casObjects + actions),
    segmentWritable: true,
  });
  assert.deepEqual(counts, {
    casObjects: String(casObjects), actions: String(actions),
    uniqueChunks: String(casObjects), casParts: String(casObjects),
  });
  assert.deepEqual(charges, {
    indexedChunkBytes: String(casObjects * block), committedEndBytes: String(casObjects * block),
    gapBytes: '0', tailBytes: '0', actionResultBytes: String(actionBytes),
  });
  const stats = fileStats(dir);
  for (const [name] of files) {
    assert.equal(observedFileLengths[name + 'Bytes'], stats[name].apparentBytes);
    assert.equal(observedStorage[name].allocatedBytes, stats[name].allocatedBytes);
  }
  assert.equal(observedStorage.totalAllocatedBytes, allocatedTotal(stats));
  return { admission, counts, charges, files: stats, observedStorage };
}

async function expectActions(owner, version, all = false) {
  const expectedVersion = ActionResult.deserialize(encodedVersions[version]);
  assert.deepEqual(await owner.get({ actionDigest: changingKey }), expectedVersion);
  const expectedStatic = ActionResult.deserialize(staticEncoded);
  for (const actionDigest of all ? staticKeys : staticKeys.slice(0, 1)) {
    assert.deepEqual(await owner.get({ actionDigest }), expectedStatic);
  }
}

async function timed(work) {
  const started = performance.now();
  await work();
  return performance.now() - started;
}

function timings(values) {
  const sorted = values.toSorted((a, b) => a - b);
  return { count: sorted.length, min: sorted[0],
    median: (sorted[Math.floor((sorted.length - 1) / 2)] + sorted[Math.floor(sorted.length / 2)]) / 2,
    max: sorted.at(-1) };
}

const delta = (after, before) => String(BigInt(after) - BigInt(before));

function allocationTrend(history) {
  const values = history.map(BigInt);
  const start = values.length - 1 - observationWindow;
  const window = values.slice(start);
  const max = samples => samples.reduce((highest, value) => value > highest ? value : highest);
  const peak = max(values);
  const previousPeak = max(values.slice(0, start + 1));
  const final = values.at(-1);
  let flatTailSamples = 1;
  while (flatTailSamples < values.length && values.at(-1 - flatTailSamples) === final) {
    flatTailSamples++;
  }
  let trend = 'varied-without-new-high-water';
  if (window.every(value => value === window[0])) trend = 'plateau';
  else if (peak > previousPeak) trend = 'new-high-water';
  return {
    maxSampledDuringChurn: String(peak),
    firstTurnAtMaximum: values.indexOf(peak),
    finalWindow: {
      firstTurn: start, lastTurn: values.length - 1, trend,
      changeBytes: String(final - window[0]), flatTailSamples,
    },
  };
}

async function run(mode) {
  const started = performance.now();
  await withStore(limits, async ({ dir, serve, maintenance }) => {
    const record = (phase, fields) => console.log(JSON.stringify({ workload, mode, phase, ...fields }));
    const puts = [];
    const updates = [];
    const churn = [];
    await serve(async owner => {
      await owner.put([hot, cold[0]]);
      for (const actionDigest of staticKeys) await owner.update({ actionDigest, actionResult: staticResult });
      await owner.update({ actionDigest: changingKey, actionResult: actionVersions[0] });
      await owner.verify([hot, cold[0]], cold.slice(1));
      await expectActions(owner, 0, true);
      const first = await sample(owner, dir, 2);
      churn.push(first.files);
      record('seeded', first);

      // A cursor pins an index revision, not a lease on the old payload.
      // Capacity polls use a separate sample and leave the cursor untouched.
      const snapshot = mode === 'pinned'
        ? await (await request(owner.inventory, '/api/inventory')).json()
        : null;
      if (snapshot) {
        assert.ok(snapshot.nextCursor);
        assert.equal(snapshot.items.length, 32);
        assert.ok(snapshot.items.some(item => item.kind === 'cas' && item.hash === cold[0].digest.hash));
      }
      for (let turn = 1; turn <= cycles; turn++) {
        const replacementMs = await timed(() => owner.put([cold[turn]]));
        const actionUpdateMs = await timed(() =>
          owner.update({ actionDigest: changingKey, actionResult: actionVersions[turn] }));
        puts.push(replacementMs);
        updates.push(actionUpdateMs);
        await owner.verify([hot, cold[turn]], [cold[turn - 1]]);
        await expectActions(owner, turn);
        const measured = await sample(owner, dir, 2);
        churn.push(measured.files);
        record('replacement', { turn, replacementMs, actionUpdateMs, ...measured });
      }
      const metrics = await (await request(owner.inventory, '/metrics')).text();
      for (const [result, count] of [['tail', cycles], ['gap', 0], ['full', 0]]) {
        assert.ok(metrics.split('\n').includes(`forge_cache_retention_items_total{outcome="${result}"} ${count}`));
      }
      await owner.verify([hot, cold[cycles]], cold.slice(0, -1));
      if (snapshot) {
        const page = await (await request(owner.inventory,
          '/api/inventory?cursor=' + encodeURIComponent(snapshot.nextCursor))).json();
        assert.equal(page.snapshot, snapshot.snapshot);
        assert.deepEqual(page.capacity, snapshot.capacity);
        assert.equal(page.items.length, 2 + actions - 32);
        assert.equal(page.nextCursor, null);
      }
      record('churn-verified', { tailReplacements: cycles, pinnedCursor: Boolean(snapshot) });
    });
    const stopped = fileStats(dir);
    record('stopped', { files: stopped });

    let reopened;
    const reopenStart = performance.now();
    await serve(async owner => {
      const readyMs = performance.now() - reopenStart;
      await owner.verify([hot, cold[cycles]], cold.slice(0, -1));
      await expectActions(owner, cycles, true);
      reopened = await sample(owner, dir, 2);
      record('reopened', { readyMs, ...reopened });
    });

    const beforeEvict = fileStats(dir);
    const evictMs = await timed(async () => {
      assert.equal(await maintenance('evict', cold[cycles].digest.hash),
        `evicted=1 invalidations=0 reclaimed_bytes=${block}\n`);
    });
    const afterEvict = fileStats(dir);
    assert.equal(delta(beforeEvict.segment.apparentBytes, afterEvict.segment.apparentBytes), String(block));
    record('offline-evict', {
      evictMs, reclaimedSegmentEndBytes: String(block), before: beforeEvict, after: afterEvict,
    });

    const afterEvictStart = performance.now();
    await serve(async owner => {
      const readyMs = performance.now() - afterEvictStart;
      await owner.verify([hot], cold);
      await expectActions(owner, cycles, true);
      record('reopened-after-evict', { readyMs, ...await sample(owner, dir, 1) });
    });

    const summarizeAllocation = bytes => {
      const history = churn.map(bytes);
      return {
        seeded: history[0],
        ...allocationTrend(history),
        finalLive: history.at(-1),
        afterClose: bytes(stopped),
        afterReopen: bytes(reopened.files),
        offlineEvictDelta: delta(bytes(afterEvict), bytes(beforeEvict)),
      };
    };
    record('summary', {
      cycles,
      throughFinalVerificationMs: performance.now() - started,
      indexAllocatedBytes: summarizeAllocation(stats => stats.index.allocatedBytes),
      totalAllocatedBytes: summarizeAllocation(allocatedTotal),
      timingsMs: { replacement: timings(puts), actionUpdate: timings(updates), evictCommand: evictMs },
    });
  });
}

await run('unpinned');
await run('pinned');
