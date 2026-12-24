import test from 'node:test';
import assert from 'node:assert/strict';
import { plan } from '../tools/capacity.mjs';

test('one PB includes replicated index and leaves target headroom', () => {
  assert.deepEqual(plan(), {
    chunks: 7629394532n, index: 488281250048n,
    replicated: 3001464843750144n, nodes: 126n,
  });
});

test('separate copies require separate hosts even when one can hold everything', () => {
  assert.equal(plan({payload: 1n}).nodes, 3n);
});

test('round up partial chunks and nodes beyond safe JS number precision', () => {
  const payload = 2n ** 60n + 1n;
  const result = plan({payload, chunk: 1024n, node: 4096n, fillPercent: 100n});
  assert.equal(result.chunks, 2n ** 50n + 1n);
  assert.ok((result.nodes - 1n) * 4096n < result.replicated);
  assert.ok(result.nodes * 4096n >= result.replicated);
});

test('reject invalid geometry', () => {
  for (const options of [{fillPercent: 101n}, {copies: 0n}, {chunk: -1n}, {node: 1n}])
    assert.throws(() => plan(options), RangeError);
});
