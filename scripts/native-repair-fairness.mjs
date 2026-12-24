// Compare quiesced repair with and without a digest-ordered blocked prefix.
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { request } from 'node:http';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { blob } from './lib/native-store.mjs';

const [executable, order, ...extra] = process.argv.slice(2);
assert.equal(process.platform, 'linux', 'Repair fairness fixture requires Linux');
assert.ok(executable && !extra.length && (!order || order === '--blocked-first'),
  'Usage: node scripts/native-repair-fairness.mjs PATH_TO_BINARY [--blocked-first]');
process.env.no_grpc_proxy = '127.0.0.1';
const binary = resolve(executable);
const defs = loader.loadSync('build/bazel/remote/execution/v2/remote_execution.proto', {
  includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true
});
const { ContentAddressableStorage } = grpc.loadPackageDefinition(defs).build.bazel.remote.execution.v2;
const { OK, NOT_FOUND } = grpc.status;
const exec = promisify(execFile);
const groups = 4;
const bytes = 1024;
const blockedCount = 48;
const recoveryCount = 8;
const sampleMs = 250;
const recoveryMs = 25000;
const env = { PATH: process.env.PATH, FORGE_MAX_BYTES: String(1 << 20), FORGE_MAX_OBJECTS: '128' };

function cohort(group, count) {
  const items = [];
  for (let nonce = 0; nonce < 8192 && items.length < count; nonce++) {
    const data = Buffer.alloc(bytes, group);
    data.writeUInt32LE(nonce);
    const item = blob(data);
    const prefix = parseInt(item.digest.hash.slice(0, 2), 16);
    if (prefix % groups === group && (group === 0 ? prefix < 64 : prefix >= 192)) items.push(item);
  }
  assert.equal(items.length, count);
  return items;
}

const cohorts = [cohort(0, blockedCount), cohort(1, recoveryCount), cohort(2, recoveryCount), cohort(3, 1)];
assert.equal(new Set(cohorts.flat().map(item => item.digest.hash)).size, cohorts.flat().length);

async function within(promise, label) {
  let timer;
  try {
    return await Promise.race([promise, new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error(label + ' timed out')), 10000);
    })]);
  } finally {
    clearTimeout(timer);
  }
}

function counter(body, name) {
  const matches = body.split('\n').filter(line => line.startsWith(name + ' '));
  assert.equal(matches.length, 1, name);
  const value = matches[0].slice(name.length + 1);
  assert.match(value, /^\d+$/);
  assert.ok(Number.isSafeInteger(Number(value)), name);
  return Number(value);
}

const groupCounters = (body, name) => Array.from({ length: groups }, (_, i) =>
  counter(body, `forge_mirror_${name}_total{group="${i}"}`));
const ownerReads = body => {
  assert.equal(counter(body, 'forge_cache_bytestream_reads_total{role="joined"}'), 0);
  return counter(body, 'forge_cache_bytestream_reads_total{role="origin"}');
};

function limits(counts) {
  return {
    version: 1, generation: '1', capacity: 65536,
    entries: counts.reduce((sum, count) => sum + count, 0),
    logical_bytes: counts.reduce((sum, count) => sum + count * bytes, 0),
    groups: counts.map((entries, group) => ({ group, entries, logical_bytes: entries * bytes }))
  };
}

async function profile(blocked) {
  const root = mkdtempSync(join(tmpdir(), 'forge-repair-fairness-'));
  const actions = join(root, 'actions');
  const controller = new AbortController();
  const { signal } = controller;
  const timer = setTimeout(() => controller.abort(new Error('Profile exceeded 60 seconds')), 60000);
  const children = new Map();
  const clients = new Set();
  const kill = () => { for (const child of children.keys()) child.kill('SIGKILL'); };
  const interrupt = name => controller.abort(new Error('Interrupted by ' + name));
  signal.addEventListener('abort', kill, { once: true });
  process.once('exit', kill);
  process.once('SIGINT', interrupt);
  process.once('SIGTERM', interrupt);

  async function start(name, port = '0', metricsPort = '0', shards = [], twoAcks = false) {
    signal.throwIfAborted();
    const dir = join(root, name);
    mkdirSync(dir, { recursive: true, mode: 0o700 });
    const args = shards.length ? ['cluster', dir, port, ...shards] : [dir, port];
    const settings = { ...env, FORGE_INVENTORY_PORT: metricsPort };
    if (twoAcks) settings.FORGE_MIRROR_ACKS = '2';
    const child = spawn(binary, args, { cwd: dir, env: settings, stdio: ['ignore', 'pipe', 'pipe'] });
    const closed = once(child, 'close');
    children.set(child, closed);
    const forget = () => children.delete(child);
    closed.then(forget, forget);
    let stderr = '';
    child.stderr.on('data', chunk => { stderr = (stderr + chunk).slice(-4096); });
    const lines = createInterface({ input: child.stdout });
    let address;
    let metrics;
    try {
      const [line] = await within(Promise.race([
        once(lines, 'line', { signal }),
        closed.then(status => assert.fail(`${name} exited before listening (${status}): ${stderr}`))
      ]), name + ' startup');
      const match = /^(127\.0\.0\.1:([1-9]\d{0,4})) inventory=(127\.0\.0\.1:([1-9]\d{0,4}))$/.exec(line);
      assert.ok(match, line);
      [, address, , metrics] = match;
      if (port !== '0') assert.equal(match[2], port);
      if (metricsPort !== '0') assert.equal(match[4], metricsPort);
    } finally {
      lines.close();
      child.stdout.resume();
    }
    const client = new ContentAddressableStorage(address, grpc.credentials.createInsecure(), {
      'grpc.enable_http_proxy': 0, 'grpc.enable_retries': 0, 'grpc.max_receive_message_length': 256 << 10
    });
    clients.add(client);
    return {
      name, port: address.split(':')[1], metricsPort: metrics.split(':')[1], metrics,
      async crash() {
        client.close();
        clients.delete(client);
        assert.ok(child.kill('SIGKILL'), name + ' exited before injection');
        assert.deepEqual(await within(closed, name + ' shutdown'), [null, 'SIGKILL'], stderr);
      },
      rpc(method, body) {
        signal.throwIfAborted();
        return promisify(client[method].bind(client))(
          { digestFunction: 1, ...body }, { deadline: Date.now() + 8000 });
      }
    };
  }

  async function scrape(server) {
    return new Promise((resolve, reject) => {
      const req = request(`http://${server.metrics}/metrics`, {
        agent: false, signal: AbortSignal.any([signal, AbortSignal.timeout(3000)])
      }, async res => {
        try {
          assert.equal(res.statusCode, 200);
          let body = '';
          for await (const chunk of res) {
            body += chunk.toString();
            assert.ok(body.length <= 16384, 'oversized metrics scrape');
          }
          resolve(body);
        } catch (error) {
          res.destroy();
          reject(error);
        }
      });
      req.on('error', reject);
      req.end();
    });
  }

  async function observeDebt(counts) {
    const until = performance.now() + 6000;
    for (;;) {
      signal.throwIfAborted();
      try {
        const { stdout, stderr } = await exec(binary, ['repair-status', actions], {
          cwd: root, env, signal, killSignal: 'SIGKILL', timeout: 3000, maxBuffer: 8192
        });
        assert.equal(stderr, '');
        assert.deepEqual(JSON.parse(stdout), limits(counts));
        return;
      } catch (error) {
        const transient = error.code === 1 && !error.stdout &&
          /repair status busy|action store busy or unavailable|cannot contact the live action authority/.test(error.stderr);
        if (!transient || performance.now() >= until) throw error;
        await sleep(250, undefined, { signal });
      }
    }
  }

  async function verify(owner, items, code = OK) {
    if (items.length === 0) return;
    const digests = items.map(item => item.digest);
    const { responses } = await owner.rpc('batchReadBlobs', { digests });
    assert.deepEqual(responses.map(response => response.digest), digests);
    for (const [i, response] of responses.entries()) {
      assert.equal(response.status?.code ?? OK, code, owner.name);
      assert.equal(response.compressor ?? 0, 0);
      assert.deepEqual(response.data, code === OK ? items[i].data : Buffer.alloc(0), owner.name);
    }
  }

  try {
    const owners = [];
    for (let i = 0; i < groups * 3; i++) owners.push(await start(`owner-${i}`));
    const shards = Array.from({ length: groups }, (_, i) =>
      owners.slice(i * 3, i * 3 + 3).map(owner => owner.port).join(','));
    let router = await start('actions', '0', '0', shards, true);
    await Promise.all([0, 3, 6].map(i => owners[i].crash()));
    const ledger = [blocked ? cohorts[0] : [], ...cohorts.slice(1)];
    const debt = [ledger[0].length, recoveryCount, recoveryCount, 0];
    for (const items of ledger) {
      if (!items.length) continue;
      const { responses } = await router.rpc('batchUpdateBlobs', { requests: items });
      assert.deepEqual(responses.map(response => response.digest), items.map(item => item.digest));
      assert.deepEqual(responses.map(response => response.status?.code ?? OK), items.map(() => OK));
    }
    assert.deepEqual(groupCounters(await scrape(router), 'degraded_write_items'), debt);
    await observeDebt(debt);
    for (const [i, owner] of owners.entries()) {
      if (![0, 3, 6].includes(i)) await verify(owner, ledger[Math.floor(i / 3)]);
    }
    await router.crash();

    for (const i of [3, 6]) {
      const { name, port, metricsPort } = owners[i];
      owners[i] = await start(name, port, metricsPort);
      await verify(owners[i], ledger[i / 3], NOT_FOUND);
    }
    const live = owners.slice(1);
    const before = await Promise.all(live.map(async owner => ownerReads(await scrape(owner))));
    assert.deepEqual(before, before.map(() => 0), 'ByteStream reads before the measured epoch');
    const started = performance.now();
    router = await start('actions', router.port, router.metricsPort, shards);
    const until = started + recoveryMs;
    const samples = [];
    let previousFailures = 0;
    let previousIssued = 0;
    let blockedBeforeRecovery = 0;
    for (;;) {
      assert.ok(performance.now() < until, JSON.stringify({ blocked, samples }));
      const issuedMs = performance.now() - started;
      const body = await scrape(router);
      const observedMs = performance.now() - started;
      const completed = groupCounters(body, 'repair_completions');
      const failed = groupCounters(body, 'repair_failures');
      assert.deepEqual(groupCounters(body, 'degraded_write_items'), [0, 0, 0, 0]);
      assert.equal(completed[0], 0);
      assert.equal(completed[3], 0);
      assert.ok(completed[1] <= recoveryCount && completed[2] <= recoveryCount, { completed });
      const last = samples.at(-1);
      if (last) assert.ok(completed.every((count, i) => count >= last.completed[i]), { last, completed });
      assert.deepEqual(failed.slice(1), [0, 0, 0]);
      assert.ok(failed[0] >= previousFailures);
      // Each first-peer transport failure sleeps 100 ms. Include one job
      // straddling the window and the entire duration of both scrapes.
      assert.ok(failed[0] - previousFailures <= 1 + Math.floor((observedMs - previousIssued) / 100),
        { failed, previousFailures, observedMs, previousIssued });
      if (!blocked) assert.equal(failed[0], 0);
      samples.push({ issuedMs, observedMs, completed, failed });
      assert.ok(observedMs <= recoveryMs, JSON.stringify({ blocked, samples }));
      previousFailures = failed[0];
      previousIssued = issuedMs;
      if (completed[1] === 0 && completed[2] === 0) blockedBeforeRecovery = failed[0];
      if (completed[1] === recoveryCount && completed[2] === recoveryCount && (!blocked || failed[0] > 0)) break;
      await sleep(sampleMs, undefined, { signal });
    }
    await observeDebt([debt[0], 0, 0, 0]);
    const reads = await Promise.all(live.map(async (owner, index) => ownerReads(await scrape(owner)) - before[index]));
    const expectedReads = [0, 0, 2 * recoveryCount, recoveryCount, recoveryCount,
      2 * recoveryCount, recoveryCount, recoveryCount, 0, 0, 0];
    assert.deepEqual(reads, expectedReads, 'owner ByteStream loads by slot (excluding permanently offline slot 0)');
    for (const [index, owner] of live.entries()) await verify(owner, ledger[Math.floor((index + 1) / 3)]);
    return {
      blocked,
      acknowledgements: ledger.map(items => items.length),
      retainedDebt: [debt[0], 0, 0, 0],
      ownerReadLoads: reads,
      blockedBeforeRecovery,
      firstCompletionMs: [1, 2].map(i => samples.find(sample => sample.completed[i] > 0).observedMs),
      allCompletedMs: samples.find(sample => sample.completed[1] === recoveryCount &&
        sample.completed[2] === recoveryCount).observedMs,
      samples
    };
  } finally {
    clearTimeout(timer);
    for (const client of clients) client.close();
    kill();
    const stopped = await Promise.allSettled([...children.values()].map(closed => within(closed, 'cleanup')));
    process.removeListener('SIGINT', interrupt);
    process.removeListener('SIGTERM', interrupt);
    if (children.size === 0) process.removeListener('exit', kill);
    for (const result of stopped) if (result.status === 'rejected') throw result.reason;
    rmSync(root, { recursive: true, force: true });
  }
}

const profiles = [];
for (const blocked of order ? [true, false] : [false, true]) profiles.push(await profile(blocked));
const control = profiles.find(result => !result.blocked);
const blocked = profiles.find(result => result.blocked);
console.log(JSON.stringify({
  workload: 'forge-repair-fairness-v1',
  platform: process.platform, arch: process.arch, node: process.version,
  sampleIntervalMs: sampleMs, recoveryBudgetMs: recoveryMs, profiles,
  observedCompletionDifferenceMs: blocked.allCompletedMs - control.allCompletedMs
}));
