// Run after npm ci with Node 24 and Linux release binaries.
// node scripts/native-rolling-load.mjs STRICT_BINARY ACKS_2_BINARY
// node scripts/native-rolling-load.mjs --strict-only STRICT_BINARY
// Each mode prints one JSONL row. Strict uses the service default (three acks).
// The candidate must accept two acks during each outage and converge without client repair.
// Samples include client encoding, response validation and failed requests.
// Each phase has 40 samples per RPC kind, so its nearest-rank p99 is the maximum.
// Recovery times are upper bounds from restart invocation to verified observation.
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, join, resolve } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { blob, digest } from './lib/native-store.mjs';
import { NOT_FOUND, OK, startCluster, transient } from './lib/rolling-load.mjs';

const WAVES = 40;
const PAYLOAD_BYTES = 4096;
const AUDIT_BATCH = 16;
const POLL_MS = 150;
const RECOVERY_MS = 20000;
const RUN_MS = 120000;
const OWNER_ORDER = [0, 1, 2];
const ACTION = { actionDigest: digest(Buffer.from('rolling-load-v1 compile')) };

function fixture(sequence) {
  const data = Buffer.alloc(PAYLOAD_BYTES);
  // Deterministic, distinct content with no random seed or clock dependency.
  for (let offset = 0; offset < data.length; offset += 4) {
    data.writeUInt32LE(Math.imul(sequence + offset, 0x9e3779b1) >>> 0, offset);
  }
  return blob(data);
}

function stats(samples) {
  const percentiles = subset => {
    const times = subset.map(sample => sample.ms).sort((a, b) => a - b);
    const rank = p => times.length ? times[Math.ceil(times.length * p) - 1] : null;
    return { count: times.length, p50: rank(0.50), p95: rank(0.95), p99: rank(0.99) };
  };
  const successes = samples.filter(sample => sample.code === OK);
  return {
    attempted: samples.length, succeeded: successes.length,
    successRate: samples.length ? successes.length / samples.length : null,
    latencyMs: { all: percentiles(samples), successful: percentiles(successes) },
    samples
  };
}

async function observeReplica(owner, checkpoint, started, deadline, signal) {
  let pending = checkpoint;
  let passes = 0;
  while (pending.length && performance.now() < deadline) {
    const missing = [];
    for (let i = 0; i < pending.length; i += AUDIT_BATCH) {
      signal.throwIfAborted();
      const remaining = deadline - performance.now();
      if (remaining <= 0) {
        missing.push(...pending.slice(i));
        break;
      }
      const batch = pending.slice(i, i + AUDIT_BATCH);
      const results = await owner.read(batch, remaining);
      for (const [j, { code }] of results.entries()) {
        if (code === OK) continue;
        assert.ok(code === NOT_FOUND || transient(code), 'unexpected replica audit status ' + code);
        missing.push(batch[j]);
      }
    }
    passes++;
    pending = missing;
    const delay = Math.min(POLL_MS, deadline - performance.now());
    if (pending.length && delay > 0) await sleep(delay, undefined, { signal });
  }
  return {
    expected: checkpoint.length, unverified: pending.length, passes,
    observedMs: pending.length ? null : performance.now() - started
  };
}

async function verifyOwner(owner, checkpoint) {
  for (let i = 0; i < checkpoint.length; i += AUDIT_BATCH) {
    const results = await owner.read(checkpoint.slice(i, i + AUDIT_BATCH));
    assert.ok(results.every(({ code }) => code === OK), 'owner is missing acknowledged bytes');
  }
}

async function run(binary, acks) {
  const started = performance.now();
  const root = mkdtempSync(join(tmpdir(), 'forge-rolling-'));
  const controller = new AbortController();
  const { signal } = controller;
  const interrupt = name => controller.abort(new Error('Interrupted by ' + name));
  process.once('SIGINT', interrupt);
  process.once('SIGTERM', interrupt);
  const remaining = () => Math.max(0, RUN_MS - (performance.now() - started));
  const timer = setTimeout(() => controller.abort(new Error('Run exceeded its time budget')), RUN_MS);
  const cluster = startCluster(binary, root, acks, { signal, remaining });
  const hot = fixture(0);
  const actionResult = { outputFiles: [{ path: 'output.o', digest: hot.digest }], exitCode: 7 };
  const ledger = [];
  const report = {
    workload: 'forge-rolling-load-v1', binary: basename(binary), requiredAcks: acks,
    platform: process.platform, arch: process.arch, node: process.version,
    wavesPerPhase: WAVES, payloadBytes: PAYLOAD_BYTES, ownerOrder: OWNER_ORDER,
    runBudgetMs: RUN_MS, recoveryBudgetMs: RECOVERY_MS, recoveryPollIntervalMs: POLL_MS,
    phases: [], restarts: []
  };
  let router;
  let sequence = 0;

  async function phase(name, owner = null) {
    const phaseStart = performance.now();
    const samples = { hotRead: [], freshWrite: [], actionGet: [] };
    async function sample(kind, work, allowMiss = false) {
      signal.throwIfAborted();
      const start = performance.now();
      const { code, source } = await work();
      samples[kind].push({ code, source, ms: performance.now() - start });
      assert.ok(code === OK || transient(code) || (allowMiss && code === NOT_FOUND),
        kind + ' returned unexpected status ' + code);
      return code;
    }
    try {
      // One outstanding operation per kind. Each closed-loop wave uses a
      // fresh immutable write and waits for all three replies before advancing.
      for (let wave = 0; wave < WAVES; wave++) {
        const item = fixture(++sequence);
        const results = await Promise.allSettled([
          sample('hotRead', async () => (await router.read([hot]))[0], true),
          sample('freshWrite', async () => {
            const reply = await router.write(item);
            if (reply.code === OK) ledger.push(item);
            return reply;
          }),
          sample('actionGet', () => router.action('getActionResult', ACTION, actionResult), true)
        ]);
        for (const result of results) if (result.status === 'rejected') throw result.reason;
      }
    } finally {
      report.phases.push({
        name, owner, durationMs: performance.now() - phaseStart,
        ...Object.fromEntries(Object.entries(samples).map(([kind, entries]) => [kind, stats(entries)]))
      });
    }
    return report.phases.at(-1);
  }

  try {
    const owners = [];
    for (const i of OWNER_ORDER) owners.push(await cluster.start('owner-' + i));
    router = await cluster.start('router', '0', owners.map(owner => owner.port));
    assert.equal((await router.write(hot)).code, OK, 'hot seed was not acknowledged');
    ledger.push(hot);
    const seedStart = performance.now();
    for (const owner of owners) {
      const seed = await observeReplica(owner, ledger, seedStart, seedStart + RECOVERY_MS, signal);
      assert.equal(seed.unverified, 0, 'hot seed did not reach all owners before warmup');
    }
    assert.equal((await router.action('updateActionResult', { ...ACTION, actionResult }, actionResult)).code,
      OK, 'hot action was not acknowledged');
    const healthy = await phase('healthy');
    for (const kind of ['hotRead', 'freshWrite', 'actionGet']) {
      assert.equal(healthy[kind].succeeded, WAVES, 'healthy control failed: ' + kind);
    }

    for (const i of OWNER_ORDER) {
      const { port } = owners[i];
      await owners[i].crash();
      const down = await phase('down', i);
      const checkpoint = ledger.slice();
      const restartStart = performance.now();
      const deadline = restartStart + RECOVERY_MS;
      const restart = { owner: i, checkpoint: null, throughReturningPhase: null };
      report.restarts.push(restart);
      // Offer traffic while opening the same store and during the direct
      // replica audit. Probe traffic does not go through the router.
      const [traffic, recovered] = await Promise.allSettled([
        phase('returning', i),
        (async () => {
          owners[i] = await cluster.start('owner-' + i, port);
          restart.listenMs = performance.now() - restartStart;
          restart.checkpoint = await observeReplica(owners[i], checkpoint, restartStart, deadline, signal);
        })()
      ]);
      for (const result of [traffic, recovered]) if (result.status === 'rejected') throw result.reason;
      assert.equal(restart.checkpoint.unverified, 0, 'returning owner did not converge within the recovery budget');
      restart.throughReturningPhase = await observeReplica(
        owners[i], ledger.slice(), restartStart, deadline, signal);
      assert.equal(restart.throughReturningPhase.unverified, 0, 'new acknowledgements did not converge before the next stop');
      if (acks === 3) assert.equal(down.freshWrite.succeeded, 0, 'strict control acknowledged a degraded write');
      else assert.ok(down.freshWrite.succeeded > 0, 'two-ack candidate acknowledged no writes during this outage');
    }

    for (const owner of owners) await verifyOwner(owner, ledger);
    assert.equal((await router.action('getActionResult', ACTION, actionResult)).code, OK);
    report.finalVerifiedOwners = owners.length;
  } catch (error) {
    report.error = error.cause ? error.message + '\n' + error.cause.message : error.message;
    throw error;
  } finally {
    clearTimeout(timer);
    try {
      await cluster.dispose();
      rmSync(root, { recursive: true, force: true });
    } catch (error) {
      report.cleanupError = error.message;
      throw error;
    } finally {
      process.removeListener('SIGINT', interrupt);
      process.removeListener('SIGTERM', interrupt);
      report.acknowledgedBlobs = ledger.length;
      report.durationMs = performance.now() - started;
      console.log(JSON.stringify(report));
    }
  }
}

const args = process.argv.slice(2);
const strictOnly = args[0] === '--strict-only';
assert.equal(args.length, 2, 'Expected STRICT_BINARY ACKS_2_BINARY or --strict-only STRICT_BINARY');
await run(resolve(strictOnly ? args[1] : args[0]), 3);
if (!strictOnly) await run(resolve(args[1]), 2);
