import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { createHash } from 'node:crypto';
import { setMaxListeners } from 'node:events';
import { mkdtempSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, join, resolve } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { promisify } from 'node:util';
import { blob } from './lib/native-store.mjs';
import { distribution } from './lib/pressure-validation.mjs';
import { NOT_FOUND, OK, startCluster, transient } from './lib/rolling-load.mjs';

const [executable, count = '8', ...extra] = process.argv.slice(2);
const waves = Number(count);
assert.ok(executable && !extra.length && /^\d+$/.test(count) && waves >= 4 && waves <= 24,
  'Usage: node scripts/native-cluster-stagger.mjs FORGE_SERVICE [WAVES (4–24)]');
const binary = resolve(executable);
const GROUPS = [0, 1, 2, 3];
const MEMBERS = [0, 1, 2];
const RESTART = [0, 1, 2, 0];
const PAYLOAD_BYTES = 4096;
const CASE_MS = 75000;
const HEAL_MS = 12000;
const POLL_MS = 125;
const AUDIT_BATCH = 16;
const MAX_RECOVERY_POLLS = 64;
process.env.no_grpc_proxy = '127.0.0.1';

function fixture(group, label) {
  for (let salt = 0; salt < 128; salt++) {
    const item = blob(createHash('shake256', { outputLength: PAYLOAD_BYTES })
      .update(`forge-stagger-v1/${group}/${label}/${salt}`).digest());
    // The first digest byte fixes the initial little-endian bucket modulo four.
    if (Number.parseInt(item.digest.hash.slice(0, 2), 16) % GROUPS.length === group) return item;
  }
  throw Error('fixture could not reach group ' + group);
}

function launcher(root) {
  // Adapt the shared single-triple launcher to four CLI triple arguments.
  // exec preserves the service PID used by the shared fault and cleanup code.
  symlinkSync(binary, join(root, 'service'));
  const path = join(root, 'launch');
  writeFileSync(path, [
    '#!/bin/sh', 'set -eu', 'service=${0%/*}/service',
    'if [ "$1" = cluster ]; then',
    '  directory=$2 port=$3', '  set -f', '  IFS=,', '  set -- $4', '  unset IFS',
    '  [ "$#" -eq 12 ]',
    '  exec "$service" cluster "$directory" "$port" "$1,$2,$3" "$4,$5,$6" "$7,$8,$9" "${10},${11},${12}"',
    'fi', 'exec "$service" "$@"', ''
  ].join('\n'), { mode: 0o700 });
  return path;
}

async function parallel(pending) {
  const results = await Promise.allSettled(pending);
  for (const result of results) if (result.status === 'rejected') throw result.reason;
  return results.map(result => result.value);
}

function stats(samples) {
  function latency(rows) {
    const { p50_ns, p95_ns, p99_ns } = distribution(rows.map(row => Math.round(row.ms * 1e6)));
    const millis = value => value === null ? null : value / 1e6;
    return { count: rows.length, p50: millis(p50_ns), p95: millis(p95_ns), p99: millis(p99_ns) };
  }
  const hits = samples.filter(sample => sample.code === OK);
  const failures = {};
  for (const { code, source } of samples) {
    if (code === OK) continue;
    const key = source + '_' + code;
    failures[key] = (failures[key] ?? 0) + 1;
  }
  return { attempted: samples.length, succeeded: hits.length, failures,
    successRate: samples.length ? hits.length / samples.length : null,
    latencyMs: { all: latency(samples), successful: latency(hits) } };
}

async function run(acks, report) {
  const root = mkdtempSync(join(tmpdir(), 'forge-stagger-'));
  const launch = launcher(root);
  const controller = new AbortController();
  const { signal } = controller;
  setMaxListeners(24, signal);
  const started = performance.now();
  const now = () => performance.now() - started;
  const remaining = () => Math.max(0, CASE_MS - now());
  const interrupt = name => controller.abort(Error('Interrupted by ' + name));
  for (const name of ['SIGINT', 'SIGTERM']) process.once(name, interrupt);
  const timer = setTimeout(() => controller.abort(Error('Stagger case exceeded its time budget')), CASE_MS);
  const cluster = startCluster(launch, root, acks, { signal, remaining });
  const owners = GROUPS.map(() => []);
  const states = GROUPS.map(() => 'online');
  const hot = GROUPS.map(group => fixture(group, 'hot'));
  const newest = hot.slice();
  const ledger = GROUPS.map(() => []);
  const outage = GROUPS.map(() => []);
  const known = new Set(hot.map(item => item.digest.hash));
  const metrics = GROUPS.map(group => ({ group, samples: [] }));
  report.groups = metrics;
  report.events = [];
  report.restarts = [];
  let router;
  let sequence = 0;

  async function readCodes(owner, items, timeout = 1500) {
    const codes = [];
    for (let offset = 0; offset < items.length; offset += AUDIT_BATCH) {
      const result = await owner.read(items.slice(offset, offset + AUDIT_BATCH), timeout);
      codes.push(...result.map(({ code }) => code));
    }
    return codes;
  }

  async function wave(stage) {
    const id = ++sequence;
    const samples = [];
    async function request(group, kind, work) {
      const state = states[group];
      const sent = performance.now();
      const { code, source } = await work();
      const sample = { wave: id, stage, state, kind, code, source, ms: performance.now() - sent };
      samples.push({ group, ...sample });
      metrics[group].samples.push(sample);
      assert.ok(code === OK || transient(code) || (kind === 'read' && code === NOT_FOUND),
        'unexpected ' + kind + ' status ' + code + ' in group ' + group);
      if (kind === 'write' && state === 'offline' && acks === 3) {
        assert.notEqual(code, OK, 'strict router acknowledged a write with its owner stopped');
      }
      return code;
    }
    // Two groups at a time keep four router calls in flight, including
    // one read and one write per group. Alternate which pair goes first.
    for (const offset of [id % 2 * 2, (1 - id % 2) * 2]) {
      await parallel(GROUPS.slice(offset, offset + 2).flatMap(group => {
        const target = id % 2 ? hot[group] : newest[group];
        const input = fixture(group, 'write/' + id);
        assert.ok(!known.has(input.digest.hash), 'workload repeated an immutable write');
        known.add(input.digest.hash);
        return [
          request(group, 'read', async () => (await router.read([target]))[0]),
          request(group, 'write', async () => {
            const result = await router.write(input);
            if (result.code === OK) {
              ledger[group].push(input);
              newest[group] = input;
              if (states[group] === 'offline') outage[group].push(input);
            }
            return result;
          })
        ];
      }));
    }
    return samples;
  }

  async function block(stage) {
    for (let i = 0; i < waves; i++) {
      const samples = await wave(stage);
      if (stage === 'baseline' || stage === 'steady') {
        assert.ok(samples.every(sample => sample.code === OK), stage + ' control had a failed RPC');
      }
    }
  }

  async function repairStatus(expected, drain = false) {
    const until = now() + 6000;
    const entries = expected.reduce((sum, item) => sum + item.entries, 0);
    const logicalBytes = expected.reduce((sum, item) => sum + item.logical_bytes, 0);
    for (;;) {
      signal.throwIfAborted();
      const left = Math.min(until - now(), remaining());
      assert.ok(left > 0, 'repair status did not reach the expected state');
      try {
        const { stdout, stderr } = await promisify(execFile)(binary, ['repair-status', join(root, 'router')], {
          signal, timeout: Math.max(1, Math.min(2500, left)), killSignal: 'SIGKILL', maxBuffer: 8192,
          env: { PATH: process.env.PATH }
        });
        assert.equal(stderr, '');
        const observed = JSON.parse(stdout);
        assert.equal(observed.version, 1);
        assert.equal(observed.generation, '1');
        assert.equal(observed.capacity, 65536);
        assert.deepEqual(observed.groups.map(item => item.group), GROUPS);
        assert.equal(observed.entries, observed.groups.reduce((sum, item) => sum + item.entries, 0));
        assert.equal(observed.logical_bytes, observed.groups.reduce((sum, item) => sum + item.logical_bytes, 0));
        if (!drain || observed.entries === 0) {
          assert.equal(observed.entries, entries);
          assert.equal(observed.logical_bytes, logicalBytes);
          assert.deepEqual(observed.groups, expected);
          return { observedMs: now(), entries, logicalBytes, groups: observed.groups };
        }
        for (const item of observed.groups) {
          assert.equal(item.logical_bytes, item.entries * PAYLOAD_BYTES);
          assert.ok(Number.isSafeInteger(item.entries) && item.entries >= 0 && item.entries <= ledger[item.group].length);
        }
      } catch (error) {
        if (error.code !== 1 || error.stdout ||
            !/repair status busy|action store busy or unavailable|cannot contact the live action authority/.test(error.stderr)) {
          throw error;
        }
      }
      await sleep(Math.max(1, Math.min(POLL_MS, until - now())), undefined, { signal });
    }
  }

  async function stop(group) {
    const member = RESTART[group];
    assert.equal(states[group], 'online');
    await owners[group][member].crash();
    states[group] = 'offline';
    report.events.push({ event: 'stopped', group, member, ms: now(), down: GROUPS.filter(id => states[id] === 'offline') });
  }

  async function rejoin(group) {
    const member = RESTART[group];
    const port = owners[group][member].port;
    const name = 'owner-' + group + '-' + member;
    const cohort = outage[group].slice();
    assert.equal(cohort.length > 0, acks === 2, 'unexpected outage acknowledgements in group ' + group);
    const otherOffline = GROUPS.filter(id => id !== group && states[id] === 'offline');
    const survivors = await parallel(MEMBERS.filter(id => id !== member)
      .map(id => readCodes(owners[group][id], cohort)));
    assert.ok(survivors.every(codes => codes.every(code => code === OK)), 'survivor lost an outage acknowledgement');

    let pending = ledger[group].slice();
    states[group] = 'returning';
    const began = now();
    const deadline = began + HEAL_MS;
    const restart = { group, member, outageAcknowledged: cohort.length, checkpoint: pending.length,
      survivorCopies: 2 * cohort.length, otherOffline, startedMs: began, polls: 0 };
    report.restarts.push(restart);
    report.events.push({ event: 'restart', group, member, ms: began, down: restart.otherOffline });
    await parallel([
      (async () => {
        owners[group][member] = await cluster.start(name, port);
        restart.listeningMs = now();
      })(),
      wave('restart-start')
    ]);
    for (;;) {
      assert.ok(now() < deadline && restart.polls < MAX_RECOVERY_POLLS, 'group ' + group + ' did not recover');
      const [{ codes, observedMs }, samples] = await parallel([
        (async () => {
          const codes = await readCodes(owners[group][member], pending);
          return { codes, observedMs: now() };
        })(),
        wave('restart-probe')
      ]);
      restart.polls++;
      assert.ok(codes.every(code => code === OK || code === NOT_FOUND || transient(code)), 'invalid recovery read status');
      pending = pending.filter((_, i) => codes[i] !== OK);
      assert.ok(now() <= deadline, 'group ' + group + ' exceeded its recovery budget');
      if (!pending.length) {
        restart.checkpointVerifiedMs ??= observedMs;
        if (samples.some(sample => sample.group === group && sample.kind === 'write' && sample.code === OK)) break;
      }
      await sleep(Math.max(1, Math.min(POLL_MS, deadline - now())), undefined, { signal });
    }
    states[group] = 'online';
    restart.rejoinedMs = now();
    report.events.push({ event: 'rejoined', group, member, ms: restart.rejoinedMs, down: restart.otherOffline });
  }

  async function finalAudit() {
    const complete = GROUPS.flatMap(group => ledger[group].map(item => ({ group, item })));
    // Verify home bytes and off-placement misses after the repair queue drains.
    for (const group of GROUPS) {
      for (const owner of owners[group]) {
        const codes = await readCodes(owner, complete.map(row => row.item), 5000);
        assert.deepEqual(codes, complete.map(row => row.group === group ? OK : NOT_FOUND));
      }
      metrics[group].acknowledged = ledger[group].length;
      metrics[group].verifiedCopies = MEMBERS.length * ledger[group].length;
      metrics[group].verifiedOffPlacementMisses = MEMBERS.length * (complete.length - ledger[group].length);
    }
  }

  try {
    for (const group of GROUPS) {
      for (const member of MEMBERS) owners[group][member] = await cluster.start('owner-' + group + '-' + member);
    }
    router = await cluster.start('router', '0', owners.flat().map(owner => owner.port));
    for (const group of GROUPS) {
      assert.equal((await router.write(hot[group])).code, OK);
      ledger[group].push(hot[group]);
      const seeded = await parallel(owners[group].map(owner => readCodes(owner, [hot[group]])));
      assert.ok(seeded.every(codes => codes[0] === OK));
    }
    await block('baseline');
    await stop(0);
    await block('outage');
    for (const group of GROUPS) {
      if (group + 1 < GROUPS.length) await stop(group + 1);
      await block('outage');
      if (group === 0) {
        report.overlapDebt = await repairStatus(GROUPS.map(group => ({
          group, entries: outage[group].length, logical_bytes: outage[group].length * PAYLOAD_BYTES
        })));
      }
      await rejoin(group);
    }
    await block('steady');
    report.drainedDebt = await repairStatus(GROUPS.map(group => ({ group, entries: 0, logical_bytes: 0 })), true);
    await finalAudit();
    for (const { group, samples } of metrics) {
      for (const state of ['online', 'offline', 'returning']) {
        assert.ok(samples.some(sample => sample.state === state && sample.kind === 'read' && sample.code === OK),
          'no verified read progress in group ' + group + ' while ' + state);
      }
    }
    report.complete = true;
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
      for (const name of ['SIGINT', 'SIGTERM']) process.removeListener(name, interrupt);
      report.elapsedMs = now();
      for (const group of metrics) {
        group.byState = Object.fromEntries(['online', 'offline', 'returning'].map(state => [
          state, Object.fromEntries(['read', 'write'].map(kind =>
            [kind, stats(group.samples.filter(sample => sample.state === state && sample.kind === kind))]))
        ]));
      }
    }
  }
}

const report = { workload: 'forge-stagger-v1', binary: basename(binary), platform: process.platform,
  arch: process.arch, node: process.version, wavesPerBlock: waves, payloadBytes: PAYLOAD_BYTES,
  caseBudgetMs: CASE_MS, healBudgetMs: HEAL_MS, cases: [] };
try {
  for (const acks of [3, 2]) {
    const phase = { requiredAcks: acks };
    report.cases.push(phase);
    await run(acks, phase);
  }
} finally {
  console.log(JSON.stringify(report));
}
