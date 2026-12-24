import { test } from 'node:test';
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { request } from 'node:http';
import { createServer } from '../src/http.mjs';

const key = 'a'.repeat(64);
async function fixture(t) {
  const objects = new Map();
  const server = createServer({
    put(kind, hash, data) {
      if (hash !== key) throw Object.assign(new Error(), { code: 'DIGEST' });
      objects.set(kind + hash, data);
    },
    get: (kind, hash) => objects.get(kind + hash) ?? null,
    inventory: () => ({ count: objects.size }),
  }, { maxUpload: 8, budget: 8 });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => { server.close(); server.closeAllConnections(); });
  return 'http://127.0.0.1:' + server.address().port;
}

test('opaque AC and CAS bytes stay independent, including empty blobs', async t => {
  const base = await fixture(t);
  for (const kind of ['ac', 'cas']) {
    const url = base + '/' + kind + '/' + key;
    assert.equal((await fetch(url)).status, 404);
    const body = Buffer.from(kind === 'cas' ? [] : [0, 254, 255]);
    assert.equal((await fetch(url, { method: 'PUT', body })).status, 200);
    const head = await fetch(url, { method: 'HEAD' });
    assert.equal(head.status, 200);
    assert.equal(head.headers.get('content-length'), String(body.length));
    assert.equal(await head.text(), '');
    assert.deepEqual(Buffer.from(await (await fetch(url)).arrayBuffer()), body);
  }
  assert.deepEqual(await (await fetch(base + '/api/inventory')).json(), { count: 2 });
});

test('reject invalid, oversized and unsupported requests before committing', async t => {
  const base = await fixture(t);
  const url = base + '/cas/' + key;
  const put = async (body, path = url) => (await fetch(path, { method: 'PUT', body, duplex: 'half' })).status;
  assert.equal(await put('a', url.slice(0, -1)), 404);
  assert.equal(await put('a', url.replace(key, 'b'.repeat(64))), 400);
  assert.equal(await put('123456789'), 413);
  assert.equal(await put((async function* () { yield '1234'; yield '56789'; })()), 413);
  assert.equal((await fetch(url, { method: 'DELETE' })).status, 405);
  assert.equal((await fetch(url)).status, 404);
  assert.equal(await put('12345678'), 200);
});

test('parallel requests cannot overcommit the buffer budget', async t => {
  const base = await fixture(t);
  const url = base + '/cas/' + key;
  const pending = request(url, {
    method: 'PUT', headers: { Expect: '100-continue', 'Content-Length': 8 },
  });
  pending.flushHeaders();
  await once(pending, 'continue');
  assert.equal((await fetch(url, { method: 'PUT', body: 'x' })).status, 503);
  pending.end('12345678');
  const [response] = await once(pending, 'response');
  response.resume();
  assert.equal(response.statusCode, 200);
  assert.equal(await (await fetch(url)).text(), '12345678');
});

test('real cache validates whole digests and preserves inventory across HTTP hits', async t => {
  const { Store, digest } = await import('../src/store.mjs');
  const store = new Store(':memory:');
  const server = createServer(store);
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => { server.close(); server.closeAllConnections(); store.close(); });
  const base = 'http://127.0.0.1:' + server.address().port;
  const snapshot = async () => (await fetch(base + '/api/inventory')).json();
  const bytes = Buffer.alloc(600_001, 0xfa);
  const url = base + '/cas/' + digest(bytes);
  assert.equal((await fetch(url, { method: 'PUT', body: bytes })).status, 200);
  const before = await snapshot();
  assert.equal((await fetch(url, { method: 'PUT', body: 'wrong' })).status, 400);
  assert.deepEqual(Buffer.from(await (await fetch(url)).arrayBuffer()), bytes);
  assert.deepEqual(await snapshot(), before);
});

test('dashboard ships with an executable inventory client', async t=>{
  const base=await fixture(t);
  const page=await fetch(base);
  assert.equal(page.status,200);
  assert.match(page.headers.get('content-type'),/text\/html/);
  const script=(await page.text()).match(/<script>([\s\S]*?)<\/script>/)[1];
  const {Script}=await import('node:vm');
  new Script(script);
  assert.match(script,/\/api\/inventory/);
});
