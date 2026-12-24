import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, join, resolve } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { blob, digest } from './lib/native-store.mjs';
import { OK, startCluster, transient } from './lib/rolling-load.mjs';

const [executable, duration = '4000', ...extra] = process.argv.slice(2);
const outageMs = Number(duration);
assert.ok(executable && !extra.length && /^\d+$/.test(duration) && outageMs >= 1000 && outageMs <= 6000,
  'Usage: node scripts/native-repair-load.mjs FORGE_SERVICE [OUTAGE_MS (1000–6000)]');

// The shared cluster helper also creates clients. Keep them off proxy routes.
process.env.no_grpc_proxy = '127.0.0.1';
const defs = loader.loadSync('build/bazel/remote/execution/v2/remote_execution.proto', {
  includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String
});
const { ContentAddressableStorage } = grpc.loadPackageDefinition(defs).build.bazel.remote.execution.v2;
const { DATA_LOSS, NOT_FOUND, RESOURCE_EXHAUSTED } = grpc.status;
const WARM_MS = 1250;
const POLL_MS = 200;
const RECOVERY_MS = 15000;
const MIN_RECOVERY_LOAD_MS = 1000;
const RUN_MS = 45000;
const PROBE_RPC_MS = 1500;
const WRITE_BYTES = 8192;
const MAX_WRITES_PER_LANE = 480;
const MAX_READS_PER_LANE = 2500;
const AUDIT_BATCH = 16;
const RETURNING = 0;

function fixture(name) {
  return blob(createHash('shake256', { outputLength: WRITE_BYTES })
    .update('forge-repair-load-v1/' + name).digest());
}

const file = fixture('file');
const log = fixture('stdout');
const action = { actionDigest: digest(Buffer.from('forge-repair-load-v1 compile')) };
const actionResult = { outputFiles: [{ path: 'output.o', digest: file.digest }], stdoutDigest: log.digest };
const ledger = new Map();
const outageWrites = [];
const binary = resolve(executable);
const root = mkdtempSync(join(tmpdir(), 'forge-repair-load-'));
const started = performance.now();
const elapsed = () => performance.now() - started;
const remaining = () => Math.max(0, RUN_MS - elapsed());
const controller = new AbortController();
const { signal } = controller;
const timer = setTimeout(() => controller.abort(new Error('Run exceeded its time budget')), RUN_MS);
const interrupt = name => controller.abort(new Error('Interrupted by ' + name));
process.once('SIGINT', interrupt);
process.once('SIGTERM', interrupt);
const cluster = startCluster(binary, root, 2, { signal, remaining });
const clients = [];
function closeClients() {
  for (const client of clients.splice(0)) client.close();
}
signal.addEventListener('abort', closeClients, { once: true });
const workers = [];
let phase = 'setup';
let offering = true;
let latest = file;

function openCas(port) {
  assert.match(port, /^[1-9]\d{0,4}$/);
  const cas = new ContentAddressableStorage('127.0.0.1:' + port, grpc.credentials.createInsecure(), {
    'grpc.use_local_subchannel_pool': 1, 'grpc.enable_http_proxy': 0, 'grpc.enable_retries': 0,
    'grpc.max_send_message_length': 256 << 10, 'grpc.max_receive_message_length': 256 << 10
  });
  clients.push(cas);
  async function call(method, request, timeout = 8000) {
    signal.throwIfAborted();
    try {
      const value = await promisify(cas[method].bind(cas))(
        { digestFunction: 1, ...request }, { deadline: Date.now() + Math.min(timeout, remaining()) });
      return { code: OK, source: 'rpc', value };
    } catch (error) {
      signal.throwIfAborted();
      assert.ok(Number.isInteger(error.code) && error.code > 0, method + ' failed without an RPC status');
      return { code: error.code, source: 'rpc' };
    }
  }

  async function singleton(method, request, item, check) {
    const reply = await call(method, request);
    if (reply.code !== OK) return reply;
    assert.equal(reply.value.responses?.length, 1, method + ' returned the wrong number of items');
    const [entry] = reply.value.responses;
    assert.deepEqual(entry.digest, item.digest);
    const code = entry.status?.code ?? OK;
    check(entry, code);
    return { code, source: 'item' };
  }

  return {
    write: item => singleton('batchUpdateBlobs', { requests: [item] }, item, () => {}),
    read: item => singleton('batchReadBlobs', { digests: [item.digest] }, item, (entry, code) => {
      assert.equal(entry.compressor ?? 0, 0);
      if (code === OK) assert.deepEqual(entry.data, item.data, 'wrong successful read bytes');
      else assert.equal(entry.data?.length ?? 0, 0, 'failed read returned payload bytes');
    }),
    async presence(entries, timeout) {
      const reply = await call('findMissingBlobs', { blobDigests: [...entries.values()] }, timeout);
      if (reply.code !== OK) return reply;
      const missing = new Set();
      for (const key of reply.value.missingBlobDigests ?? []) {
        assert.ok(entries.has(key.hash) && !missing.has(key.hash), 'unexpected missing digest');
        assert.deepEqual(key, entries.get(key.hash));
        missing.add(key.hash);
      }
      return { code: OK, source: 'rpc', missing };
    }
  };
}

const report = {
  workload: 'forge-repair-load-v1', binary: basename(binary), requiredAcks: 2,
  platform: process.platform, arch: process.arch, node: process.version,
  config: { owner: RETURNING, outageMs, warmMs: WARM_MS, pollMs: POLL_MS,
    probeRpcMs: PROBE_RPC_MS, recoveryMs: RECOVERY_MS, minRecoveryLoadMs: MIN_RECOVERY_LOAD_MS, runMs: RUN_MS,
    writeBytes: WRITE_BYTES, maxWritesPerLane: MAX_WRITES_PER_LANE, maxReadsPerLane: MAX_READS_PER_LANE },
  timesMs: {}, missingCopies: [], lanes: []
};

function acknowledge(item) {
  assert.ok(!ledger.has(item.digest.hash), 'workload repeated an immutable write');
  ledger.set(item.digest.hash, item);
}

function dispatchLane(name, delayMs, limit, work) {
  const samples = [];
  report.lanes.push({ name, delayMs, samples });
  workers.push((async () => {
    for (let index = 0; offering; index++) {
      signal.throwIfAborted();
      assert.ok(index < limit, name + ' exhausted its request budget');
      const issuedPhase = phase;
      const issuedMs = elapsed();
      const { code, source } = await work(index, issuedPhase);
      samples.push({ phase: issuedPhase, completedPhase: phase, issuedMs, durationMs: elapsed() - issuedMs,
        code, source });
      assert.notEqual(code, DATA_LOSS, name + ' reported data loss');
      assert.ok(code === OK || code === NOT_FOUND || code === RESOURCE_EXHAUSTED || transient(code),
        name + ' reported unexpected status ' + code);
      if (offering) await sleep(delayMs, undefined, { signal });
    }
  })().catch(error => controller.abort(error)));
}

function summary(samples) {
  const latencies = list => {
    const sorted = list.map(({ durationMs }) => durationMs).sort((a, b) => a - b);
    const rank = p => sorted.length ? sorted[Math.ceil(p * sorted.length) - 1] : null;
    return { count: sorted.length, p50: rank(0.5), p95: rank(0.95), p99: rank(0.99), max: sorted.at(-1) ?? null };
  };
  const hits = samples.filter(sample => sample.code === OK);
  const errors = {};
  for (const sample of samples) {
    if (sample.code === OK) continue;
    const key = sample.source + '_' + sample.code;
    errors[key] = (errors[key] ?? 0) + 1;
  }
  return {
    attempted: samples.length, succeeded: hits.length,
    successRate: samples.length ? hits.length / samples.length : null, errors,
    latencyMs: { all: latencies(samples), succeeded: latencies(hits) }
  };
}

function progress(name) {
  for (const lane of report.lanes) {
    assert.ok(lane.samples.some(sample => sample.phase === name && sample.completedPhase === name && sample.code === OK),
      lane.name + ' made no successful progress during ' + name);
  }
}

function keys(entries = ledger.values()) {
  return new Map(Array.from(entries, ({ digest }) => [digest.hash, digest]));
}

let cohort;
let lastCohortMissing;
async function probeReturning(cas, deadline) {
  const issuedMs = elapsed();
  assert.ok(issuedMs < deadline, 'Returning owner did not converge before its deadline');
  const entries = keys();
  const { code, missing } = await cas.presence(entries, Math.min(PROBE_RPC_MS, deadline - issuedMs));
  const sample = {
    phase, issuedMs, observedMs: elapsed(), code,
    acknowledged: entries.size, outageCohort: cohort.size,
    outstanding: missing?.size ?? null,
    outageOutstanding: null
  };
  if (missing) {
    const absent = new Set([...missing].filter(hash => cohort.has(hash)));
    sample.outageOutstanding = absent.size;
    for (const hash of absent) {
      assert.ok(lastCohortMissing.has(hash), 'a previously present outage copy disappeared');
    }
    lastCohortMissing = absent;
    if (phase === 'recovery' && !absent.size) report.timesMs.firstOutageZero ??= sample.observedMs;
  }
  report.missingCopies.push(sample);
  assert.ok(missing || transient(code) || code === RESOURCE_EXHAUSTED, 'direct presence failed with status ' + code);
  return sample;
}

async function observeConvergence(cas, deadline, minimumMs) {
  for (;;) {
    const sample = await probeReturning(cas, deadline);
    if (sample.outstanding === 0 && sample.observedMs >= minimumMs && sample.observedMs <= deadline) {
      return sample;
    }
    const delay = Math.min(POLL_MS, deadline - elapsed());
    assert.ok(delay > 0, 'Returning owner did not converge before its deadline');
    await sleep(delay, undefined, { signal });
  }
}

async function verifyCopies(owners) {
  const entries = [...ledger.values()];
  report.verifiedCopies = Array(owners.length).fill(0);
  for (const [index, owner] of owners.entries()) {
    for (let offset = 0; offset < entries.length; offset += AUDIT_BATCH) {
      const results = await owner.read(entries.slice(offset, offset + AUDIT_BATCH));
      assert.ok(results.every(({ code }) => code === OK), 'acknowledged copy unavailable on owner ' + index);
      report.verifiedCopies[index] += results.length;
    }
  }
}

try {
  const owners = [];
  for (let index = 0; index < 3; index++) owners.push(await cluster.start('owner-' + index));
  const router = await cluster.start('router', '0', owners.map(owner => owner.port));
  for (const entry of [file, log]) {
    assert.equal((await router.write(entry)).code, OK, 'stable output write failed');
    acknowledge(entry);
  }
  assert.equal((await router.action('updateActionResult', { ...action, actionResult }, actionResult)).code, OK);
  for (const owner of owners) {
    assert.ok((await owner.read([file, log])).every(({ code }) => code === OK), 'stable seed missing on owner');
  }

  phase = 'healthy';
  report.timesMs.loadStart = elapsed();
  for (let lane = 0; lane < 2; lane++) {
    const cas = openCas(router.port);
    dispatchLane('write-' + lane, 50, MAX_WRITES_PER_LANE, async (index, issuedPhase) => {
      const entry = fixture('write/' + lane + '/' + index);
      const reply = await cas.write(entry);
      if (reply.code === OK) {
        acknowledge(entry);
        latest = entry;
        if (issuedPhase === 'outage' && phase === 'outage') outageWrites.push(entry);
      }
      return reply;
    });
  }
  const hotReader = openCas(router.port);
  const freshReader = openCas(router.port);
  dispatchLane('read-file', 12, MAX_READS_PER_LANE, () => hotReader.read(file));
  dispatchLane('read-fresh', 12, MAX_READS_PER_LANE, () => freshReader.read(latest));
  dispatchLane('get-action', 25, MAX_READS_PER_LANE, () => router.action('getActionResult', action, actionResult));

  await sleep(WARM_MS, undefined, { signal });
  progress('healthy');
  phase = 'stopping';
  const { port } = owners[RETURNING];
  await owners[RETURNING].crash();
  phase = 'outage';
  report.timesMs.stopped = elapsed();
  const outageEnd = report.timesMs.stopped + outageMs;
  for (;;) {
    report.missingCopies.push({ phase, observedMs: elapsed(), outageCohort: outageWrites.length,
      outageOutstanding: outageWrites.length, evidence: 'fresh acknowledgements while the owner was stopped' });
    const delay = Math.min(POLL_MS, outageEnd - elapsed());
    if (delay <= 0) break;
    await sleep(delay, undefined, { signal });
  }
  cohort = keys(outageWrites);
  lastCohortMissing = new Set(cohort.keys());
  assert.ok(cohort.size > 0, 'no degraded acknowledgements to repair');
  report.timesMs.cohortFrozen = elapsed();
  // Verify the two acknowledged copies while the returning member is still down.
  // New writes may continue while the fixed cohort is checked.
  report.survivorPresenceChecks = [];
  for (const survivor of owners.slice(1)) {
    const presence = await openCas(survivor.port).presence(cohort, PROBE_RPC_MS);
    assert.equal(presence.code, OK, 'survivor presence unavailable');
    report.survivorPresenceChecks.push({ checked: cohort.size, missing: presence.missing.size });
    assert.equal(presence.missing.size, 0, 'survivor was missing an acknowledged outage write');
  }
  progress('outage');

  phase = 'recovery';
  report.timesMs.restart = elapsed();
  report.timesMs.stoppedDuration = report.timesMs.restart - report.timesMs.stopped;
  const recoveryDeadline = report.timesMs.restart + RECOVERY_MS;
  owners[RETURNING] = await cluster.start('owner-' + RETURNING, port);
  report.timesMs.listening = elapsed();
  const returning = openCas(port);
  const converged = await observeConvergence(
    returning, recoveryDeadline, report.timesMs.restart + MIN_RECOVERY_LOAD_MS);
  report.timesMs.convergedUnderLoad = converged.observedMs;
  progress('recovery');

  phase = 'drain';
  offering = false;
  await Promise.all(workers);
  signal.throwIfAborted();
  // Include all in-flight acknowledgements in the final frozen ledger.
  const drained = await observeConvergence(returning, elapsed() + 5000, 0);
  report.timesMs.finalPresence = drained.observedMs;
  await verifyCopies(owners);
  assert.equal((await router.action('getActionResult', action, actionResult)).code, OK);
  report.verifiedAction = true;
  report.timesMs.verified = elapsed();
} catch (error) {
  report.error = error.cause ? error.message + '\n' + error.cause.message : error.message;
  throw error;
} finally {
  clearTimeout(timer);
  offering = false;
  closeClients();
  signal.removeEventListener('abort', closeClients);
  try {
    await cluster.dispose();
    await Promise.all(workers);
    rmSync(root, { recursive: true, force: true });
  } catch (error) {
    report.cleanupError = error.message;
    throw error;
  } finally {
    process.removeListener('SIGINT', interrupt);
    process.removeListener('SIGTERM', interrupt);
    report.acknowledged = ledger.size;
    report.outageCohort = cohort?.size ?? null;
    report.totalMs = elapsed();
    for (const lane of report.lanes) {
      lane.byPhase = Object.fromEntries(['healthy', 'stopping', 'outage', 'recovery', 'drain']
        .map(name => [name, summary(lane.samples.filter(sample => sample.phase === name))]));
    }
    console.log(JSON.stringify(report));
  }
}
