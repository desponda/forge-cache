// Fixed frontend series used to account for the replay and scripted owner.
import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';

export async function ramCounters(address) {
  assert.match(address, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
  const signal = AbortSignal.timeout(5000);
  for (;;) {
    const response = await fetch('http://' + address + '/metrics', { signal });
    const text = await response.text();
    if (response.status === 503) {
      await delay(10, undefined, { signal });
      continue;
    }
    assert.equal(response.status, 200);
    const counters = Object.fromEntries([...text.matchAll(
      /^forge_cache_frontend_ram_(hits|misses|verified_fills|failures|coalesced_joins)_total (\d+)$/gm
    )].map(([, key, value]) => [key, Number(value)]));
    assert.equal(Object.keys(counters).length, 5);
    assert.ok(Object.values(counters).every(Number.isSafeInteger));
    return counters;
  }
}
