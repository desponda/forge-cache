// Capacity planning only. All byte counts are integers, PB and TB are decimal.
const ceil = (n, d) => (n + d - 1n) / d;

export function plan({
  payload = 10n ** 15n,
  chunk = 128n * 1024n,
  indexEntry = 64n,
  copies = 3n,
  node = 32n * 10n ** 12n,
  fillPercent = 75n,
} = {}) {
  for (const value of [payload, chunk, indexEntry, copies, node, fillPercent]) {
    if (typeof value !== 'bigint' || value <= 0n) throw new RangeError('Expected positive integer');
  }
  if (fillPercent > 100n) throw new RangeError('Fill percentage exceeds 100');
  const chunks = ceil(payload, chunk);
  const index = chunks * indexEntry;
  const replicated = copies * (payload + index);
  const usable = node * fillPercent / 100n;
  if (!usable) throw new RangeError('No usable bytes per node');
  const bySpace = ceil(replicated, usable);
  const nodes = bySpace > copies ? bySpace : copies;
  return { chunks, index, replicated, nodes };
}

if (import.meta.main) {
  const [pb = '1', copies = '3', tb = '32', fill = '75'] = process.argv.slice(2);
  console.log('Model only | unique PB, copies, TB/node, target fill %', pb, copies, tb, fill);
  console.log('mean KiB | unique chunks | index bytes per copy | replicated bytes | min nodes');
  for (const kib of [16, 64, 128, 256]) {
    const result = plan({ payload: BigInt(pb) * 10n ** 15n, chunk: BigInt(kib) * 1024n,
      copies: BigInt(copies), node: BigInt(tb) * 10n ** 12n, fillPercent: BigInt(fill) });
    console.log([kib, result.chunks, result.index, result.replicated, result.nodes].join(' | '));
  }
}
