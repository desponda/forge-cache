// v1. Repeat the FIFO pressure trace with zero or four closed-loop readers.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { withStore } from './lib/native-store.mjs';
import {
  files, actionDigest, actionResult, encoded, block, measure, audit, counters
} from './lib/pressure-workload.mjs';

process.env.no_grpc_proxy = '127.0.0.1';
const trials = process.argv.length === 4 ? process.argv.pop() : '1';
assert.equal(process.argv.length, 3, 'Expected PATH_TO_BINARY [trials]');
assert.match(trials, /^(?:[1-9]|1[0-2])$/, 'Expected 1..12 trials');

const now = process.hrtime.bigint;
const capacity = 9 * block + encoded.length;
const pinned = files[0];

async function readPinned(owner) {
  const { responses } = await owner.read({ digests: [pinned.digest] });
  assert.equal(responses.length, 1);
  const [reply] = responses;
  assert.deepEqual(reply.digest, pinned.digest);
  assert.equal(reply.status?.code ?? 0, 0);
  assert.equal(reply.compressor, 0);
  assert.ok(reply.data.equals(pinned.data));
}

async function mixed(owner, readers) {
  const lanes = Array.from({ length: readers }, () => ({ samples_ns: [], progress: 0 }));
  await Promise.all(lanes.map(() => readPinned(owner)));
  let replies = 0;
  let finished = false;
  async function batchUpdate(request) {
    const response = await owner.batchUpdate(request);
    replies++;
    return response;
  }
  async function reader(lane) {
    while (!finished) {
      const start = now();
      await readPinned(owner);
      // Verify in-flight replies even if they finish outside the writer window.
      if (finished) return;
      const ns = Number(now() - start);
      assert.ok(lane.samples_ns.length < 4096, 'read sample budget exceeded');
      lane.samples_ns.push(ns);
      if (replies > 0 && replies < 128) lane.progress++;
    }
  }
  // measure starts its clock synchronously before dispatching the first wave.
  const writer = measure({ batchUpdate }).finally(() => { finished = true; });
  const [measured] = await Promise.all([writer, ...lanes.map(reader)]);
  assert.equal(replies, 128);
  return { ...measured, lanes };
}

function peakRss(pid) {
  if (process.platform !== 'linux') return null;
  try {
    const status = readFileSync('/proc/' + pid + '/status', 'utf8');
    const match = status.match(/^VmHWM:\s+(\d+) kB$/m);
    return match ? Number(match[1]) : null;
  } catch (error) {
    if (['ENOENT', 'EACCES', 'EPERM'].includes(error.code)) return null;
    throw error;
  }
}

async function run(trial, readers) {
  const limits = {
    FORGE_RETENTION: 'fifo', FORGE_MAX_BYTES: String(capacity),
    FORGE_MAX_OBJECTS: '256', FORGE_MAX_PARTS: '512',
    FORGE_INVENTORY_PORT: '0', FORGE_TRACK_OWNERS: undefined
  };
  await withStore(limits, async ({ serve }) => {
    let measured, metrics, hits, peak, uploadBefore, upload;
    await serve(async owner => {
      for (const file of files.slice(0, 8)) await owner.put([file]);
      await owner.update({ actionDigest, actionResult });
      await counters(owner.inventory, true, { succeeded: 0, rejected: 0, results: [] }, lines => {
        uploadBefore = lines;
      });
      measured = await mixed(owner, readers);
      peak = peakRss(owner.pid);
      metrics = await counters(owner.inventory, true, measured, lines => { upload = lines; });
      hits = await audit(owner, measured.results, true);
    });
    await serve(async owner => assert.deepEqual(await audit(owner, measured.results, true), hits));
    console.log(JSON.stringify({
      version: 1, trial, mode: 'pressure', writers: 4, readers, capacity_bytes: capacity,
      ...measured, metrics, upload_before: uploadBefore, upload, peak_rss_kib: peak,
      survivor_indices: hits, verified_reopen: true
    }));
  });
}

for (let trial = 1; trial <= Number(trials); trial++) {
  for (const readers of trial % 2 ? [0, 4] : [4, 0]) await run(trial, readers);
}
