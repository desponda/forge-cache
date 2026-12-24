// v1. Four singleton BatchUpdateBlobs RPCs per wave on one loopback channel.
import assert from 'node:assert/strict';
import { withStore } from './lib/native-store.mjs';
import { files, actionDigest, actionResult, encoded, block, measure, audit, counters } from './lib/pressure-workload.mjs';

process.env.no_grpc_proxy = '127.0.0.1';
const trials = process.argv.length === 4 ? process.argv.pop() : '1';
assert.equal(process.argv.length, 3, 'Expected PATH_TO_BINARY [trials]');
assert.match(trials, /^(?:[1-9]|1[0-2])$/, 'Expected 1..12 trials');

async function run(trial, pressure) {
  const capacity = (pressure ? 9 : 137) * block + encoded.length;
  const limits = {
    FORGE_RETENTION: 'fifo', FORGE_MAX_BYTES: String(capacity),
    FORGE_MAX_OBJECTS: '256', FORGE_MAX_PARTS: '512',
    FORGE_INVENTORY_PORT: '0', FORGE_TRACK_OWNERS: undefined
  };
  await withStore(limits, async ({ serve }) => {
    let measured, metrics, hits;
    await serve(async owner => {
      for (const file of files.slice(0, 8)) await owner.put([file]);
      await owner.update({ actionDigest, actionResult });
      measured = await measure(owner);
      if (!pressure) assert.equal(measured.rejected, 0);
      metrics = await counters(owner.inventory, pressure, measured);
      hits = await audit(owner, measured.results, pressure);
    });
    await serve(async owner => assert.deepEqual(await audit(owner, measured.results, pressure), hits));
    console.log(JSON.stringify({
      version: 1, trial, mode: pressure ? 'pressure' : 'append', writers: 4,
      capacity_bytes: capacity, ...measured, metrics, survivor_indices: hits, verified_reopen: true
    }));
  });
}

for (let trial = 1; trial <= Number(trials); trial++) {
  await run(trial, trial % 2 === 1);
  await run(trial, trial % 2 === 0);
}
