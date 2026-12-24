import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import {
  appendFileSync, closeSync, ftruncateSync, openSync, readFileSync, renameSync, statSync,
  truncateSync, writeSync
} from 'node:fs';
import { join } from 'node:path';
import grpc from '@grpc/grpc-js';
import { blob, digest, withStore } from './lib/native-store.mjs';

process.env.no_grpc_proxy = '127.0.0.1';
const { RESOURCE_EXHAUSTED } = grpc.status;

const segment = 'payload.v1.seg';
const index = 'index.v1.redb';
const accounting = ({ admission, counts, charges }) => ({ admission, counts, charges });
const reportsAvailableSpace = process.platform === 'linux';
const quota = (limit, used) => ({
  limit: String(limit), used: String(used), remaining: String(BigInt(limit) - BigInt(used))
});
function limits(bytes, objects, parts, policy) {
  return {
    FORGE_INVENTORY_PORT: '0',
    FORGE_TRACK_OWNERS: undefined,
    FORGE_RETENTION: policy,
    FORGE_MAX_BYTES: String(bytes),
    FORGE_MAX_OBJECTS: String(objects),
    FORGE_MAX_PARTS: String(parts)
  };
}

function dashboard(address) {
  const request = (path, extra) => fetch('http://' + address + path, {
    signal: AbortSignal.timeout(5000), ...extra
  });
  async function json(path) {
    const response = await request(path);
    assert.equal(response.status, 200);
    assert.equal(response.headers.get('cache-control'), 'no-store');
    return response.json();
  }
  return {
    request,
    capacity: () => json('/api/capacity'),
    page: cursor => json('/api/inventory' + (cursor ? '?cursor=' + encodeURIComponent(cursor) : ''))
  };
}

// File lengths come from an independent stat, while quota expectations come
// from fixed chunk boundaries and explicitly sized action encodings.
function expect(capacity, dir, ceiling, state) {
  const {bytes, objects, parts} = ceiling;
  const {cas, casParts, chunks, actions, indexed, end, tail, actionBytes} = state;
  const { observedStorage, ...logicalAndLengths } = capacity;
  assert.deepEqual(logicalAndLengths, {
    admission: {
      bytes: quota(bytes, end + tail + actionBytes),
      objects: quota(objects, cas + actions),
      parts: quota(parts, casParts + actions),
      segmentWritable: true
    },
    counts: {
      casObjects: String(cas), actions: String(actions),
      uniqueChunks: String(chunks), casParts: String(casParts)
    },
    charges: {
      indexedChunkBytes: String(indexed), committedEndBytes: String(end),
      gapBytes: String(end - indexed), tailBytes: String(tail), actionResultBytes: String(actionBytes)
    },
    observedFileLengths: {
      segmentBytes: String(statSync(join(dir, segment), {bigint: true}).size),
      indexBytes: String(statSync(join(dir, index), {bigint: true}).size)
    }
  });
  expectPhysical(observedStorage, [
    ['segment', join(dir, segment)],
    ['index', join(dir, index)]
  ]);
}

function availableSpace(paths) {
  if (!reportsAvailableSpace) return [];
  // stat -f reports available blocks, fundamental block size and block count.
  // Node's statfs transfer size can differ from the filesystem fragment size.
  const data = execFileSync('stat', ['-f', '-c', '%a %S %b', ...paths],
    { encoding: 'utf8', timeout: 3000 });
  return data.trim().split('\n').map(line => {
    const [available, fragment, blocks] = line.split(' ').map(BigInt);
    return [available * fragment, fragment, blocks * fragment];
  });
}

function expectPhysical(physical, files) {
  const filesystem = availableSpace(files.map(([, path]) => path));
  assert.ok(physical);
  let allocationSum = 0n;
  for (const [i, [name, path]] of files.entries()) {
    const { allocatedBytes, filesystemAvailableBytes } = physical[name];
    const allocated = statSync(path, { bigint: true }).blocks * 512n;
    assert.equal(allocatedBytes, String(allocated));
    allocationSum += allocated;
    if (!reportsAvailableSpace) {
      assert.equal(filesystemAvailableBytes, null);
      continue;
    }
    assert.match(filesystemAvailableBytes, /^(0|[1-9]\d{0,19})$/);
    const bytes = BigInt(filesystemAvailableBytes);
    const [expected, fragment, total] = filesystem[i];
    assert.equal(bytes % fragment, 0n);
    assert.ok(bytes <= total);
    // Separate sampling can observe unrelated writes on a shared test mount.
    const tolerance = 16n << 20n;
    assert.ok(bytes + tolerance >= expected && bytes <= expected + tolerance,
      `${name} available bytes ${bytes} differ from statvfs ${expected}`);
  }
  assert.equal(physical.totalAllocatedBytes, files.length === 2 ? String(allocationSum) : null);
}

// Leave aligned zero blocks unwritten in a byte-identical copy. The caller
// keeps the source idle until the copy finishes.
function copySparseIndex(source, destination) {
  const { size } = statSync(source);
  assert.ok(size > 0 && size <= (16 << 20), 'fixture index exceeds sparse copy bound');
  const contents = readFileSync(source);
  const fd = openSync(destination, 'wx', 0o600);
  try {
    ftruncateSync(fd, contents.length);
    for (let offset = 0; offset < contents.length; offset += 4096) {
      const page = contents.subarray(offset, offset + 4096);
      if (page.some(byte => byte !== 0)) {
        assert.equal(writeSync(fd, page, 0, page.length, offset), page.length);
      }
    }
  } finally {
    closeSync(fd);
  }
  assert.ok(readFileSync(destination).equals(contents), 'sparse copy changed the index contents');
}

const unit = 256 << 10;
const prefix = blob(Buffer.alloc(unit, 7));
const repeated = blob(Buffer.concat([prefix.data, prefix.data]));
const small = Array.from({length: 33}, (_, n) => blob(Buffer.from([n])));
const more = blob(Buffer.alloc(unit, 8));
const rejected = blob(Buffer.from('over capacity'));
const actionDigest = digest(Buffer.from('compile'));
const ceiling = { bytes: 2 * unit + 40, objects: 37, parts: 38 };
const initial = {
  cas: 35, casParts: 36, chunks: 34, actions: 1, indexed: unit + 33, end: unit + 33,
  tail: 0, actionBytes: 2
};
const fullSlots = {
  cas: 36, casParts: 37, chunks: 35, actions: 1, indexed: 2 * unit + 33, end: 2 * unit + 33,
  tail: 0, actionBytes: 3
};
await withStore(limits(ceiling.bytes, ceiling.objects, ceiling.parts), async ({ dir, serve }) => {
  await serve(async ({ inventory, put, verify, update }) => {
    const api = dashboard(inventory);
    assert.equal((await api.request('/api/capacity?cursor=bad')).status, 400);
    assert.equal((await api.request('/api/capacity', {method: 'POST'})).status, 405);
    assert.equal((await api.request('/api/capacity', {
      headers: {origin: 'https://example.invalid'}
    })).status, 403);
    await put([prefix, repeated, ...small]);
    await update({ actionDigest, actionResult: { exitCode: 1 } });
    const first = await api.page();
    assert.ok(first.nextCursor);
    assert.equal(first.items.length, 32);
    expect(first.capacity, dir, ceiling, initial);
    await put([prefix, repeated]); // Duplicate writes must change no charge.
    const unchanged = await api.capacity();
    expect(unchanged, dir, ceiling, initial);
    assert.deepEqual(accounting(unchanged), accounting(first.capacity));
    await put([more]);
    await update({ actionDigest, actionResult: { exitCode: 128 } });
    await put([rejected], RESOURCE_EXHAUSTED);
    const live = await api.capacity();
    expect(live, dir, ceiling, fullSlots);
    assert.notDeepEqual(accounting(live), accounting(first.capacity));
    const second = await api.page(first.nextCursor);
    assert.equal(second.snapshot, first.snapshot);
    assert.deepEqual(second.capacity, first.capacity);
    assert.deepEqual(second.totals, first.totals);
    assert.equal(second.items.find(item => item.kind === 'action').sizeBytes, 2);
    assert.equal(second.nextCursor, null);
    assert.equal((await api.request('/api/inventory?cursor=' + first.nextCursor)).status, 410);
    assert.deepEqual(accounting((await api.page()).capacity), accounting(live));
    await verify([prefix, repeated, more], [rejected]);
  });

  // Emulate an abandoned suffix left before index publication, with the
  // writer stopped. Its physical length is preserved and charged on reopen.
  appendFileSync(join(dir, segment), Buffer.alloc(4));
  await serve(async ({ inventory, update, get, verify }) => {
    const api = dashboard(inventory);
    const state = { ...fullSlots, tail: 4 };
    expect(await api.capacity(), dir, ceiling, state);
    await assert.rejects(update({ actionDigest, actionResult: { exitCode: 16384 } }),
      { code: RESOURCE_EXHAUSTED });
    assert.equal((await get({ actionDigest })).exitCode, 128);
    await verify([prefix, repeated, more], [rejected]);
    expect(await api.capacity(), dir, ceiling, state);
  });
});

const [old, survivor, replacement] = [4096, 4096, 1024].map((n, i) => blob(Buffer.alloc(n, i + 1)));
const retentionLimits = { bytes: 8192, objects: 8, parts: 8 };
const retained = {
  cas: 2, casParts: 2, chunks: 2, actions: 0, indexed: 5120, end: 8192,
  tail: 0, actionBytes: 0
};
await withStore(limits(8192, 8, 8, 'fifo'), async ({ dir, serve }) => {
  await serve(async ({ inventory, put, verify }) => {
    await put([old, survivor]);
    const api = dashboard(inventory);
    expect(await api.capacity(), dir, retentionLimits, { ...retained, indexed: 8192 });
    await put([replacement]);
    await verify([survivor, replacement], [old]);
    expect(await api.capacity(), dir, retentionLimits, retained);
  });
  await serve(async ({ inventory, verify }) => {
    await verify([survivor, replacement], [old]);
    expect(await dashboard(inventory).capacity(), dir, retentionLimits, retained);
  });
});

const maximum = (1n << 64n) - 1n;
await withStore(limits(maximum, maximum, maximum), async ({ dir, serve }) => {
  const sparseSeed = blob(Buffer.from('sparse index fixture'));
  const indexPath = join(dir, index);
  await serve(async ({ inventory, put, update }) => {
    const api = dashboard(inventory);
    const { admission } = await api.capacity();
    for (const unit of ['bytes', 'objects', 'parts']) {
      assert.deepEqual(admission[unit], quota(maximum, 0));
    }
    // Simulate an unavailable metadata observation without changing the
    // open index transaction or allowing writes in the temporary store.
    const path = indexPath;
    const hidden = path + '.hidden';
    renameSync(path, hidden);
    try {
      const sample = await api.capacity();
      assert.deepEqual(sample.admission, admission);
      assert.deepEqual(sample.observedFileLengths, { segmentBytes: '0', indexBytes: null });
      assert.deepEqual(sample.observedStorage.index, { allocatedBytes: null, filesystemAvailableBytes: null });
      expectPhysical(sample.observedStorage, [['segment', join(dir, segment)]]);
      // The idle owner retains its original handle. Exercise a synthetic
      // sparse file at the observed path without handing it to redb.
      const apparentBytes = 8 << 20;
      const fd = openSync(path, 'wx', 0o600);
      try {
        assert.equal(writeSync(fd, Buffer.from([1])), 1);
        ftruncateSync(fd, apparentBytes);
      } finally {
        closeSync(fd);
      }
      const sparse = await api.capacity();
      assert.deepEqual(sparse.admission, admission);
      assert.equal(sparse.observedFileLengths.indexBytes, String(apparentBytes));
      expectPhysical(sparse.observedStorage, [['segment', join(dir, segment)], ['index', path]]);
      console.log(`Synthetic index-path sample measured ${apparentBytes} apparent bytes and ${sparse.observedStorage.index.allocatedBytes} allocated bytes`);
    } finally {
      renameSync(hidden, path);
    }
    await put([sparseSeed]);
    await update({ actionDigest, actionResult: { exitCode: 1 } });
  });

  const sparseIndexPath = indexPath + '.sparse';
  copySparseIndex(indexPath, sparseIndexPath);
  renameSync(sparseIndexPath, indexPath);
  // Extend the seeded segment while the owner is stopped. Sparse-capable
  // filesystems represent the added tail without allocating its blocks.
  const bytes = 16 << 20;
  const path = join(dir, segment);
  truncateSync(path, bytes);
  const allocation = statSync(path, { bigint: true }).blocks * 512n;
  await serve(async ({ inventory, verify, get }) => {
    const sample = await dashboard(inventory).capacity();
    assert.equal(sample.observedFileLengths.segmentBytes, String(bytes));
    assert.equal(sample.charges.tailBytes, String(bytes - sparseSeed.data.length));
    assert.deepEqual(sample.admission.bytes, quota(maximum, bytes + 2));
    assert.equal(sample.observedStorage.segment.allocatedBytes, String(allocation));
    expectPhysical(sample.observedStorage, [['segment', path], ['index', indexPath]]);
    await verify([sparseSeed]);
    assert.equal((await get({ actionDigest })).exitCode, 1);
    console.log(`Segment measured ${bytes} apparent bytes and ${allocation} allocated bytes`);
    console.log(`Copied index measured ${sample.observedFileLengths.indexBytes} apparent bytes and ${sample.observedStorage.index.allocatedBytes} allocated bytes`);
  });
});

console.log('Native owner capacity passed accounting, physical storage, retention, restart and snapshot checks');
