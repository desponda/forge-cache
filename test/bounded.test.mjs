import test from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { once } from 'node:events';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { Store } from '../src/store.mjs';
import { createServer } from '../src/http.mjs';
import { api } from '../src/grpc.mjs';

const hash = bytes => createHash('sha256').update(bytes).digest('hex');

function fixture(t, maxBytes, mode = 'cdc') {
  const dir = mkdtempSync(join(tmpdir(), 'forge-oracle-'));
  const file = join(dir, 'cache.db');
  const open = () => new Store(file, { maxBytes, mode });
  const cache = { file, store: open(), restart() {
    this.store.close();
    this.store = open();
  }};
  const reader = new DatabaseSync(file, { readOnly: true });
  t.after(() => {
    reader.close();
    cache.store.close();
    rmSync(dir, { recursive: true, force: true });
  });
  return { cache, reader };
}

// Reconstruct from raw tables without touching the replacement policy.
// Expected values contain original bytes, independent of store digests.
function audit(reader, inventory, expected, maxBytes, revision) {
  reader.exec('BEGIN');
  try {
    assert.equal(reader.prepare('SELECT revision FROM counters').get().revision, revision);
    assert.equal(inventory.revision, revision);
    assert.equal(inventory.maxBytes, maxBytes);
    const manifests = reader.prepare('SELECT * FROM objects').all();
    const parts = reader.prepare('SELECT seq,chunk FROM parts WHERE obj=? ORDER BY seq');
    assert.deepEqual(reader.prepare('PRAGMA foreign_key_check').all(), []);
    const chunks = new Map(reader.prepare('SELECT id,data FROM chunks').all()
      .map(({ id, data }) => [id, data]));
    const reachable = new Set();
    let logical = 0;
    assert.equal(manifests.length, expected.size);
    assert.equal(inventory.objects.length, expected.size);
    for (const { id, kind, key, bytes, hash: storedHash } of manifests) {
      const rows = parts.all(id);
      const payload = Buffer.concat(rows.map(({ seq, chunk }, index) => {
        assert.equal(seq, index);
        reachable.add(chunk);
        assert.equal(hash(chunks.get(chunk)), chunk);
        return chunks.get(chunk);
      }));
      assert.deepEqual(payload, expected.get(kind + key));
      assert.equal(hash(payload), storedHash);
      assert.equal(bytes, payload.length);
      logical += bytes;
      const item = inventory.objects.find(o => o.kind === kind && o.key === key);
      assert.equal(item.hash, storedHash);
      assert.equal(item.bytes, bytes);
      assert.equal(item.parts, rows.length);
    }
    assert.deepEqual(reachable, new Set(chunks.keys()));
    let unique = 0;
    for (const id of reachable) unique += chunks.get(id).length;
    assert.ok(unique <= maxBytes);
    assert.equal(inventory.logical, logical);
    assert.equal(inventory.uniqueBytes, unique);
    assert.equal(inventory.sharedBytes, logical - unique);
    assert.equal(inventory.chunks, reachable.size);
  } finally {
    reader.exec('ROLLBACK');
  }
}

const seed = 31027;
for (const mode of ['whole', 'cdc']) {
  test(`CAS LRU matches a byte map after every request, ${mode}, seed=${seed}`, async t => {
    const cap = 32;
    const { cache, reader } = fixture(t, cap, mode);
    const server = createServer(cache.store);
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    t.after(() => server.close());
    const url = 'http://127.0.0.1:' + server.address().port + '/api/inventory';
    const model = new Map();
    let state = seed, revision = 0, evictions = 0, inserted = 0;
    const random = n => {
      state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
      return (state >>> 8) % n;
    };
    // Single-chunk objects isolate policy from boundary selection.
    const pool = Array.from({ length: 10 }, (_, i) => Buffer.alloc(i + 1, i));
    for (let step = 0; step < 100; step++) {
      const data = pool[random(pool.length)], key = hash(data), id = 'cas' + key;
      if (random(3) === 0) {
        assert.deepEqual(cache.store.get('cas', key), model.get(id) ?? null);
        if (model.delete(id)) model.set(id, data);
      } else {
        cache.store.put('cas', key, data);
        if (!model.delete(id)) {
          revision++;
          inserted += data.length;
        }
        model.set(id, data);
        while ([...model.values()].reduce((sum, b) => sum + b.length, 0) > cap) {
          model.delete(model.keys().next().value);
          evictions++;
        }
      }
      const inventory = await (await fetch(url)).json();
      audit(reader, inventory, model, cap, revision);
      assert.equal(inventory.evictions, evictions);
      assert.equal(inventory.inserted, inserted);
    }
    assert.ok(evictions > 0);
    cache.restart();
    audit(reader, cache.store.inventory(), model, cap, revision);
  });
}

test('CDC repeated parts survive owner replacement, duplicates, empty blobs and restart', t => {
  const block = Buffer.alloc(262144, 7), cap = 2 * block.length + 4;
  const { cache, reader } = fixture(t, cap);
  const model = new Map();
  let revision = 0;
  function put(kind, data, key = hash(data)) {
    cache.store.put(kind, key, data);
    if (!model.get(kind + key)?.equals(data)) revision++;
    model.set(kind + key, data);
    audit(reader, cache.store.inventory(), model, cap, revision);
  }
  put('cas', Buffer.alloc(0));
  put('cas', block);
  put('cas', block);
  put('ac', Buffer.concat([block, block, Buffer.from('tail')]), hash(block));
  assert.equal(cache.store.inventory().uniqueBytes, block.length + 4);
  put('ac', Buffer.from('next'), hash(block));
  cache.restart();
  audit(reader, cache.store.inventory(), model, cap, revision);
  assert.deepEqual(cache.store.get('cas', hash(block)), block);
});

test('quota boundaries and late eviction failure preserve contents and recency', t => {
  const { cache, reader } = fixture(t, 4);
  const { store, file } = cache;
  const [a, b, c, large] = ['aa', 'bb', 'cc', '12345'].map(s => Buffer.from(s));
  const put = data => store.put('cas', hash(data), data);
  put(a);
  put(b);
  const before = store.inventory();
  assert.throws(() => put(large), RangeError);
  const fault = new DatabaseSync(file);
  try {
    fault.exec("CREATE TRIGGER fail AFTER DELETE ON objects BEGIN SELECT RAISE(ABORT,'fault'); END");
    assert.throws(() => put(c), /fault/);
    fault.exec('DROP TRIGGER fail');
  } finally { fault.close(); }
  const expected = new Map([a,b].map(b => ['cas' + hash(b), b]));
  audit(reader, store.inventory(), expected, 4, before.revision);
  assert.equal(store.inventory().evictions, 0);
  put(c);
  assert.equal(store.get('cas', hash(a)), null);
  assert.deepEqual(store.get('cas', hash(b)), b);
  assert.deepEqual(store.get('cas', hash(c)), c);
});

test('verified hits leave SQLite data_version and application write counters unchanged', t => {
  const { cache, reader } = fixture(t, 100);
  const { store } = cache;
  const version = () => reader.prepare('PRAGMA data_version').get().data_version;
  const data = Buffer.from('library'), key = hash(data);
  const initial = version();
  store.put('cas', key, data);
  const baseline = version(), writes = { ...store.writes() };
  assert.notEqual(initial, baseline);
  assert.equal(writes.payloadBytes, data.length);
  for (let i = 0; i < 64; i++) assert.deepEqual(store.get('cas', key), data);
  assert.deepEqual(store.writes(), writes);
  assert.equal(writes.refreshBytes, 0);
  assert.equal(version(), baseline);
});

test('HTTP action lookups miss for evicted outputs, even after a delayed action upload', async t => {
  const { cache } = fixture(t, 1024);
  const { store } = cache;
  const server = createServer(store);
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => server.close());
  const output = Buffer.alloc(600, 1), other = Buffer.alloc(600, 2);
  const actionKey = hash('action');
  const result = api.ActionResult.serialize({
    outputFiles: [{ path: 'out', digest: { hash: hash(output), sizeBytes: output.length } }]
  });
  const url = 'http://127.0.0.1:' + server.address().port + '/ac/' + actionKey;
  store.put('cas', hash(output), output);
  store.put('ac', actionKey, result);
  const hit = await fetch(url);
  assert.equal(hit.status, 200);
  assert.deepEqual(Buffer.from(await hit.arrayBuffer()), result);
  store.put('cas', hash(other), other);
  assert.equal(store.get('cas', hash(output)), null);
  assert.equal(store.get('ac', actionKey), null);
  store.put('ac', actionKey, result);
  for (const method of ['GET', 'HEAD']) assert.equal((await fetch(url, { method })).status, 404);
});

test('an AC replacement cannot evict its own CAS output', t => {
  const { cache, reader } = fixture(t, 8);
  const { store } = cache;
  const output = Buffer.from('binary'), value = Buffer.from('ok'), key = hash('action');
  store.put('cas', hash(output), output);
  store.put('ac', key, value);
  assert.throws(() => store.put('ac', key, Buffer.from('big')), RangeError);
  const expected = new Map([['cas' + hash(output), output], ['ac' + key, value]]);
  audit(reader, store.inventory(), expected, 8, 2);
});

test('CDC eviction must remove both owners to reclaim a shared chunk', t => {
  const block = Buffer.alloc(262144, 7);
  const first = Buffer.concat([block, Buffer.from('a')]);
  const second = Buffer.concat([block, Buffer.from('b')]);
  const incoming = Buffer.from('xyz');
  const cap = block.length + 2;
  const { cache, reader } = fixture(t, cap);
  const model = new Map();
  for (const data of [first, second]) {
    cache.store.put('cas', hash(data), data);
    model.set('cas' + hash(data), data);
    audit(reader, cache.store.inventory(), model, cap, model.size);
  }
  assert.equal(cache.store.inventory().uniqueBytes, cap);
  cache.store.put('cas', hash(incoming), incoming);
  const inventory = cache.store.inventory();
  audit(reader, inventory, new Map([['cas' + hash(incoming), incoming]]), cap, 3);
  assert.equal(inventory.evictions, 2);
});

test('HTTP serves implicit empty outputs, rejects oversized puts and misses malformed actions', async t => {
  const { cache: { store } } = fixture(t, 256);
  const server = createServer(store);
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => server.close());
  const url = 'http://127.0.0.1:' + server.address().port;
  const key = hash('action'), empty = hash('');
  const ac = url + '/ac/' + key;
  store.put('ac', key, Buffer.from([255]));
  assert.equal((await fetch(ac)).status, 404);
  store.put('ac', key, api.ActionResult.serialize({
    outputFiles: [{ path: 'out', digest: { hash: empty, sizeBytes: 0 } }]
  }));
  const before = store.inventory();
  const body = Buffer.alloc(257);
  assert.equal((await fetch(url + '/cas/' + hash(body), {method:'PUT',body})).status, 507);
  assert.equal((await fetch(ac)).status, 200);
  const response = await fetch(url + '/cas/' + empty);
  assert.equal(response.status, 200);
  assert.equal((await response.arrayBuffer()).byteLength, 0);
  assert.deepEqual(store.inventory(), before);
});

test('smaller restart budget refuses to discard live objects', t => {
  const { cache } = fixture(t, 4);
  const data = Buffer.from('1234');
  cache.store.put('cas', hash(data), data);
  assert.throws(() => new Store(cache.file, {maxBytes:3}), RangeError);
  cache.restart();
  assert.deepEqual(cache.store.get('cas', hash(data)), data);
});

test('SQLite automatic rollback preserves the original error and permits retry', t => {
  const { cache: { file, store } } = fixture(t, 4);
  const a = Buffer.from('aa'), b = Buffer.from('bbb');
  store.put('cas', hash(a), a);
  const before = store.inventory();
  const fault = new DatabaseSync(file);
  try {
    fault.exec("CREATE TRIGGER cancel AFTER DELETE ON objects BEGIN SELECT RAISE(ROLLBACK,'automatic rollback'); END");
    assert.throws(() => store.put('cas', hash(b), b), /automatic rollback/);
    fault.exec('DROP TRIGGER cancel');
  } finally { fault.close(); }
  assert.deepEqual(store.inventory(), before);
  store.put('cas', hash(b), b);
  assert.deepEqual(store.get('cas', hash(b)), b);
});
