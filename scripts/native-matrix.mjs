import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { blob, digest } from './lib/native-store.mjs';

const [executable, groups = '4', ...extra] = process.argv.slice(2);
assert.ok(executable && ['2', '4'].includes(groups) && !extra.length,
  'Usage: node scripts/native-matrix.mjs FORGE_SERVICE [2|4]');
const binary = resolve(executable);
const groupCount = Number(groups);
const groupIds = Array.from({ length: groupCount }, (_, index) => index);
const { OK, UNAVAILABLE, NOT_FOUND, INVALID_ARGUMENT, DEADLINE_EXCEEDED } = grpc.status;
const defs = loader.loadSync('build/bazel/remote/execution/v2/remote_execution.proto', {
  includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String
});
const { ContentAddressableStorage, ActionCache, ActionResult } =
  grpc.loadPackageDefinition(defs).build.bazel.remote.execution.v2;
const CASE_MS = 65000;
const HEAL_MS = 20000;

// At initial widths 2 and 4, the first SHA-256 byte alone determines the
// remainder of the little-endian placement prefix. Never read the router map.
function fixture(group, label) {
  for (let salt = 0; salt < 128; salt++) {
    const item = blob(Buffer.from(`forge-matrix-v1/${groupCount}/${group}/${label}/${salt}`));
    if (Number.parseInt(item.digest.hash.slice(0, 2), 16) % groupCount === group) return { group, ...item };
  }
  throw new Error('fixture search budget exhausted');
}

async function bounded(work, ms, message) {
  let timer;
  try {
    return await Promise.race([work, new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error(message)), Math.max(1, ms));
    })]);
  } finally {
    clearTimeout(timer);
  }
}

function processes(root, acks, signal, remaining) {
  const active = new Map();
  function kill(child) {
    if (child.pid && child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
  }
  function killAll() {
    for (const child of active.keys()) kill(child);
  }
  signal.addEventListener('abort', killAll, { once: true });
  process.once('exit', killAll);

  async function start(name, port = '0', layout) {
    signal.throwIfAborted();
    const dir = join(root, name);
    mkdirSync(dir, { mode: 0o700, recursive: true });
    const env = { PATH: process.env.PATH, FORGE_MAX_BYTES: '16777216', FORGE_MAX_OBJECTS: '1024' };
    if (layout && acks === 2) env.FORGE_MIRROR_ACKS = '2';
    const args = layout ? ['cluster', dir, port, ...layout] : [dir, port];
    const child = spawn(binary, args, { cwd: dir, env, stdio: ['ignore', 'pipe', 'pipe'] });
    let client;
    let spawnError;
    let stderr = '';
    child.on('error', error => { spawnError = error; });
    child.stderr.on('data', data => { stderr = (stderr + data.toString()).slice(-2048); });
    const closed = new Promise(succeed => child.once('close', (code, reason) => {
      active.delete(child);
      client?.close();
      succeed({ code, reason });
    }));
    async function stop() {
      kill(child);
      try {
        return await bounded(closed, 3000, name + ' did not terminate after SIGKILL');
      } catch (error) {
        client?.close();
        child.stdout.destroy();
        child.stderr.destroy();
        child.unref();
        throw error;
      }
    }
    active.set(child, stop);

    try {
      const listening = new Promise((succeed, reject) => {
        let prefix = '';
        let done = false;
        child.stdout.on('data', data => {
          if (done) return;
          const newline = data.indexOf(10);
          const length = newline < 0 ? data.length : newline;
          if (prefix.length + length > 64) {
            done = true;
            reject(Error(name + ' listening announcement exceeds 64 bytes'));
            return;
          }
          prefix += data.subarray(0, length).toString('ascii');
          if (newline < 0) return;
          done = true;
          succeed(prefix.trim());
        });
      });
      const address = await bounded(Promise.race([listening, closed.then(({ code, reason }) => {
        throw spawnError ?? Error(name + ' ended before listening (' + (reason ?? code) + ')');
      })]), Math.min(10000, remaining()), name + ' did not announce a listening address');
      assert.match(address, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
      const actualPort = address.split(':')[1];
      if (port !== '0') assert.equal(actualPort, port);
      signal.throwIfAborted();
      client = connect(address, signal, remaining);
      return { ...client, port: actualPort, async crash() {
        const result = await stop();
        signal.throwIfAborted();
        assert.equal(result.reason, 'SIGKILL', name + ' ended before fault injection');
      } };
    } catch (error) {
      await stop();
      signal.throwIfAborted();
      throw new Error(name + ' startup failed' + (stderr ? '\n' + stderr.trim() : ''), { cause: error });
    }
  }

  async function dispose() {
    try {
      await parallel([...active.values()].map(stop => stop()));
    } finally {
      signal.removeEventListener('abort', killAll);
      if (!active.size) process.removeListener('exit', killAll);
    }
  }
  return { start, dispose };
}

function connect(address, signal, remaining) {
  const options = { 'grpc.enable_retries': 0, 'grpc.enable_http_proxy': 0,
    'grpc.max_send_message_length': 256 << 10, 'grpc.max_receive_message_length': 256 << 10 };
  const cas = new ContentAddressableStorage(address, grpc.credentials.createInsecure(), options);
  const ac = new ActionCache(address, grpc.credentials.createInsecure(), options);
  async function call(client, method, request, timeout = 8000) {
    signal.throwIfAborted();
    try {
      const value = await promisify(client[method].bind(client))(
        { digestFunction: 1, ...request }, { deadline: Date.now() + Math.min(timeout, remaining()) });
      return { code: OK, value };
    } catch (error) {
      signal.throwIfAborted();
      if (error.code !== UNAVAILABLE && error.code !== NOT_FOUND && error.code !== DEADLINE_EXCEEDED) throw error;
      return { code: error.code };
    }
  }

  async function batch(items, write, timeout) {
    const reply = write
      ? await call(cas, 'batchUpdateBlobs', { requests: items.map(({ digest, data }) => ({ digest, data })) })
      : await call(cas, 'batchReadBlobs', { digests: items.map(item => item.digest) }, timeout);
    if (reply.code !== OK) return reply;
    assert.equal(reply.value.responses?.length, items.length);
    const codes = reply.value.responses.map((entry, index) => {
      const expected = items[index];
      const code = entry.status?.code ?? OK;
      assert.deepEqual(entry.digest, expected.digest, 'batch response digest or order changed');
      if (!write) {
        assert.equal(entry.compressor ?? 0, 0);
        if (code === OK) assert.deepEqual(entry.data, expected.data, 'wrong successful read bytes');
        else assert.equal(entry.data?.length ?? 0, 0, 'failed read returned payload bytes');
      }
      return code;
    });
    return { code: OK, codes };
  }

  return {
    close() { cas.close(); ac.close(); },
    write: items => batch(items, true),
    read: (items, timeout) => batch(items, false, timeout),
    find: items => call(cas, 'findMissingBlobs', { blobDigests: items.map(item => item.digest) }, 1500),
    async action(method, request, expected) {
      const reply = await call(ac, method, request);
      if (reply.code === OK) assert.deepEqual(reply.value, ActionResult.deserialize(ActionResult.serialize(expected)));
      return reply.code;
    }
  };
}

async function parallel(pending) {
  const outcomes = await Promise.allSettled(pending);
  for (const outcome of outcomes) if (outcome.status === 'rejected') throw outcome.reason;
  return outcomes.map(outcome => outcome.value);
}

function expectBatch(reply, codes) {
  assert.deepEqual(reply, { code: OK, codes });
}

function expectUnavailable(reply) {
  // A client deadline cannot establish that the router refused the operation.
  assert.equal(reply.code, UNAVAILABLE);
}

function probeMissing({ code, codes }) {
  if (code !== OK) {
    assert.ok(code === UNAVAILABLE || code === DEADLINE_EXCEEDED, 'unexpected replica audit status');
    return true;
  }
  assert.ok(codes.every(item => item === OK || item === NOT_FOUND), 'unexpected replica item audit status');
  return codes.includes(NOT_FOUND);
}

const mixed = items => [items.at(-1), ...items];
const ok = items => items.map(() => OK);
const absent = items => items.map(() => NOT_FOUND);
const actionKey = { actionDigest: digest(Buffer.from('forge-matrix-v1 action')) };
const actionFor = (items, exitCode) => ({
  outputFiles: items.map(({ group, digest }) => ({ path: 'group-' + group + '.o', digest })),
  stdoutDigest: items.at(-1).digest, exitCode
});

async function run(acks, report) {
  const root = mkdtempSync(join(tmpdir(), 'forge-matrix-'));
  const controller = new AbortController();
  const { signal } = controller;
  const start = performance.now();
  const timer = setTimeout(() => controller.abort(new Error('matrix case exceeded its time budget')), CASE_MS);
  const interrupt = name => controller.abort(Error('Interrupted by ' + name));
  process.once('SIGINT', interrupt);
  process.once('SIGTERM', interrupt);
  const cluster = processes(root, acks, signal, () => Math.max(0, CASE_MS - (performance.now() - start)));
  const owners = groupIds.map(() => []);
  const ports = groupIds.map(() => []);
  const name = (group, member) => 'owner-' + group + '-' + member;
  const boot = async (group, member) => {
    const owner = await cluster.start(name(group, member), ports[group][member]);
    owners[group][member] = owner;
    ports[group][member] = owner.port;
  };
  const acknowledged = new Map();
  const record = items => { for (const item of items) acknowledged.set(item.digest.hash, item); };
  const stable = groupIds.map(group => fixture(group, 'stable'));
  const invalid = fixture(0, 'invalid');
  const invalidWire = { ...invalid, data: Buffer.from(invalid.data) };
  invalidWire.data[0] ^= 1;
  const unseen = fixture(groupCount - 1, 'unseen');
  const outage = groupIds.map(group => fixture(group, 'single-outage'));
  const doubleDenied = groupIds.map(group => fixture(group, 'double-outage'));
  const swapDenied = fixture(0, 'swap-denied');
  const ghost = fixture(0, 'wrong-identity-only');
  const controlGroups = groupIds.slice(groupCount === 4 ? 2 : 1);
  let expectedAction = actionFor(stable, 3);
  let router;

  async function assertAction() {
    assert.equal(await router.action('getActionResult', actionKey, expectedAction), OK);
  }
  async function publish(value, code) {
    assert.equal(await router.action('updateActionResult', { ...actionKey, actionResult: value }, value), code);
    if (code === OK) expectedAction = value;
    await assertAction();
  }
  async function writeAck(items) {
    const batch = mixed(items);
    expectBatch(await router.write(batch), ok(batch));
    record(items);
  }
  async function readStable() {
    const request = mixed(stable);
    expectBatch(await router.read(request), ok(request));
    await assertAction();
  }
  async function progress(label) {
    const entries = controlGroups.map(group => fixture(group, 'control/' + label));
    await writeAck(entries);
    expectBatch(await router.read(entries), ok(entries));
    return entries.length;
  }
  async function waitReady(items, deadline) {
    for (;;) {
      const found = await router.find(items);
      if (found.code === OK) {
        assert.deepEqual(found.value.missingBlobDigests ?? [], []);
        return;
      }
      assert.ok([UNAVAILABLE, DEADLINE_EXCEEDED].includes(found.code) && performance.now() < deadline,
        'restored group did not become ready');
      await sleep(125, undefined, { signal });
    }
  }

  try {
    report.phase = 'bootstrap';
    for (const group of groupIds) for (let member = 0; member < 3; member++) await boot(group, member);
    router = await cluster.start('actions', '0', ports.map(triple => triple.join(',')));
    const initial = [...mixed(stable), invalidWire];
    expectBatch(await router.write(initial), [...ok(initial.slice(0, -1)), INVALID_ARGUMENT]);
    record(stable);
    expectBatch(await router.read([...mixed(stable), unseen]), [...ok(mixed(stable)), NOT_FOUND]);
    await publish(expectedAction, OK);
    // Check membership without consulting router placement or relying on a fallback read.
    for (const group of groupIds) {
      const expected = stable.map(item => item.group === group ? OK : NOT_FOUND);
      for (const owner of owners[group]) expectBatch(await owner.read(stable), expected);
    }

    report.phase = 'simultaneous-single-outages';
    await parallel([owners[0][2].crash(), owners[1][0].crash()]);
    const input = mixed(outage);
    if (acks === 2) {
      expectBatch(await router.write(input), ok(input));
      record(outage);
      for (const [group, members] of [[0, [0, 1]], [1, [1, 2]]]) {
        for (const member of members) {
          expectBatch(await owners[group][member].read([outage[group]]), [OK]);
        }
      }
      await publish(actionFor(outage, 7), OK);
    } else {
      expectUnavailable(await router.write(input));
      await publish(actionFor(stable, 7), UNAVAILABLE);
    }
    report.singleOutages = { groups: [0, 1], mixedWriteCode: acks === 2 ? OK : UNAVAILABLE,
      mixedAcknowledged: acks === 2 ? outage.length : 0, actionUpdateCode: acks === 2 ? OK : UNAVAILABLE };
    await readStable();
    if (groupCount === 4 || acks === 2) report.singleOutages.controlWrites = await progress('single');

    report.phase = 'same-group-double-outage';
    await owners[0][1].crash();
    expectUnavailable(await router.write(mixed(doubleDenied)));
    expectUnavailable(await router.find([stable[0], stable[1]]));
    await publish({ ...expectedAction, exitCode: 9 }, UNAVAILABLE);
    await readStable();
    if (acks === 2) expectBatch(await router.read(outage), ok(outage));
    report.doubleOutage = { group: 0, writeCode: UNAVAILABLE, presenceCode: UNAVAILABLE,
      actionUpdateCode: UNAVAILABLE, oldActionAvailable: true };
    if (groupCount === 4 || acks === 2) report.doubleOutage.controlWrites = await progress('double');

    report.phase = 'swapped-owners';
    // Both real volumes remain live but are rejected at the other pinned endpoint.
    const swapped = await parallel([
      cluster.start(name(0, 1), ports[0][2]), cluster.start(name(0, 2), ports[0][1])
    ]);
    expectBatch(await swapped[0].write([ghost]), [OK]);
    expectBatch(await swapped[0].read([ghost]), [OK]);
    const wrongRead = await router.read([ghost, stable[1]]);
    assert.equal(wrongRead.code, OK);
    assert.ok([NOT_FOUND, UNAVAILABLE].includes(wrongRead.codes[0]), 'router read from an unpinned volume');
    assert.equal(wrongRead.codes[1], OK);
    expectUnavailable(await router.write([swapDenied]));
    for (const owner of swapped) {
      expectBatch(await owner.read([stable[0], swapDenied]), [OK, NOT_FOUND]);
      if (acks === 2) expectBatch(await owner.read([outage[0]]), owner === swapped[0] ? [OK] : [NOT_FOUND]);
    }
    await publish({ ...expectedAction, exitCode: 11 }, UNAVAILABLE);
    report.swappedOwners = { group: 0, members: [1, 2], routerGhostCode: wrongRead.codes[0],
      writeCode: UNAVAILABLE, actionUpdateCode: UNAVAILABLE, targetedWritesOnSwappedOwners: 0 };
    if (groupCount === 4 || acks === 2) report.swappedOwners.controlWrites = await progress('swapped');
    await parallel(swapped.map(owner => owner.crash()));

    report.phase = 'automatic-healing';
    // At width two the other group was also affected. Restore it first so
    // the strict control can make progress during the group's later recovery.
    const healDeadline = performance.now() + HEAL_MS;
    if (groupCount === 2) {
      await boot(1, 0);
      await waitReady([stable[1]], healDeadline);
    }
    const returning = [[0, 1], [0, 2], [1, 0]];
    const frozen = [...acknowledged.values()];
    const initialProgress = await parallel([
      progress('restart'), ...returning.filter(([group]) => groupCount === 4 || group === 0)
        .map(([group, member]) => boot(group, member))
    ]);
    report.healing = { returningOwners: returning.length, controlGroups,
      controlWrites: initialProgress[0], probeRounds: 0, outageCopiesRequired: acks === 2 ? 2 : 0 };
    for (let round = 0; ; round++) {
      assert.ok(round < 96 && performance.now() < healDeadline, 'returning owners did not converge');
      const [writes, ...probes] = await parallel([
        progress('heal-' + round),
        ...returning.map(([group, member]) => {
          const expected = frozen.filter(item => item.group === group);
          return owners[group][member].read(expected, 1500);
        })
      ]);
      assert.ok(performance.now() <= healDeadline, 'returning owners exceeded their recovery budget');
      report.healing.controlWrites += writes;
      report.healing.probeRounds++;
      const missing = probes.map(probeMissing).includes(true);
      if (!missing) break;
      await sleep(125, undefined, { signal });
    }
    await readStable();
    expectBatch(await router.read([ghost]), [OK]);
    await waitReady(stable, healDeadline);
    const restoredWrites = groupIds.map(group => fixture(group, 'restored'));
    await writeAck(restoredWrites);
    for (;;) {
      const probes = await parallel(owners.flatMap((members, group) =>
        members.map(owner => owner.read([restoredWrites[group]], 1500))));
      assert.ok(performance.now() < healDeadline, 'post-recovery mixed batch did not reach all owners');
      if (!probes.map(probeMissing).includes(true)) break;
      await sleep(125, undefined, { signal });
    }
    report.healing.restoredMixedWrites = restoredWrites.length;

    report.phase = 'final-owner-audit';
    const entries = [...acknowledged.values(), invalid, unseen];
    report.verifiedCopies = 0;
    report.verifiedAbsences = 0;
    for (const group of groupIds) {
      for (const owner of owners[group]) {
        for (let i = 0; i < entries.length; i += 32) {
          const chunk = entries.slice(i, i + 32);
          const expected = chunk.map(item => item.group === group && acknowledged.has(item.digest.hash) ? OK : NOT_FOUND);
          expectBatch(await owner.read(chunk), expected);
          report.verifiedCopies += expected.filter(code => code === OK).length;
          report.verifiedAbsences += expected.filter(code => code === NOT_FOUND).length;
        }
      }
    }
    assert.equal(report.verifiedCopies, 3 * acknowledged.size);
    report.acknowledgedDigests = acknowledged.size;
    report.phase = 'complete';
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
    }
  }
}

const summary = { workload: 'forge-matrix-v1', groups: groupCount, ownersPerGroup: 3, cases: [] };
try {
  for (const acks of [3, 2]) {
    const report = { requiredAcks: acks };
    summary.cases.push(report);
    await run(acks, report);
  }
} finally {
  console.log(JSON.stringify(summary));
}
