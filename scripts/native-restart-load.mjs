// Small owner-only restart benchmark. Each cell seeds a fresh disposable store.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { mkdtempSync, readFileSync, rmSync, statfsSync, statSync } from 'node:fs';
import { arch, cpus, platform, release, tmpdir, totalmem } from 'node:os';
import { basename, resolve, join } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { parseArgs, promisify } from 'node:util';

const WORKLOAD = 'forge-owner-restart-v1';
const PROFILES = {
  default: {},
  inventory: { FORGE_INVENTORY_PORT: '0' },
  'inventory-tracked': { FORGE_INVENTORY_PORT: '0', FORGE_TRACK_OWNERS: '1' },
  fifo: { FORGE_INVENTORY_PORT: '0', FORGE_RETENTION: 'fifo' }
};
const SHUTDOWNS = ['SIGTERM', 'SIGKILL'];
const LANES = 4;
const WAVES = 16;
const BATCH = 64;
const MAX_BYTES = 128 << 20;
const MAX_OBJECTS = 16384;
const MAX_PARTS = 32768;
const LIMITS = {
  FORGE_MAX_BYTES: String(MAX_BYTES),
  FORGE_MAX_OBJECTS: String(MAX_OBJECTS),
  FORGE_MAX_PARTS: String(MAX_PARTS)
};
const now = () => process.hrtime.bigint();
const elapsed = (start, end = now()) => Number(end - start);

const { values, positionals } = parseArgs({
  allowPositionals: true,
  options: {
    objects: { type: 'string', default: '64,1024' },
    'object-bytes': { type: 'string', default: '4096' },
    trials: { type: 'string', default: '1' },
    'model-only': { type: 'boolean' },
    'no-owner-phases': { type: 'boolean' }
  }
});
const decimal = (text, lo, hi) => {
  assert.match(text, /^[1-9]\d*$/);
  const n = Number(text);
  assert.ok(Number.isSafeInteger(n) && n >= lo && n <= hi, `expected ${lo} through ${hi}`);
  return n;
};
const counts = values.objects.split(',').map(value => decimal(value, 1, MAX_OBJECTS));
assert.ok(counts.length <= 4 && new Set(counts).size === counts.length, 'expected up to four distinct object counts');
const objectBytes = decimal(values['object-bytes'], 4096, 16384);
assert.ok([4096, 16384].includes(objectBytes), 'object bytes must be 4096 or 16384');
const trials = decimal(values.trials, 1, 5);
assert.ok(counts.every(count => count * objectBytes <= 64 * 1024 ** 2), 'each cell is capped at 64 MiB seeded');
const seedBytes = counts.reduce((sum, count) => sum + count * objectBytes, 0);
assert.ok(seedBytes * trials * Object.keys(PROFILES).length * SHUTDOWNS.length <= 4 * 1024 ** 3,
  'the matrix is capped at 4 GiB seeded in total');

function payload(index) {
  const data = Buffer.allocUnsafe(objectBytes);
  let state = (0x9e3779b9 + index) >>> 0;
  data.writeUInt32LE(index, 0);
  for (let offset = 4; offset < objectBytes; offset += 4) {
    state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
    data.writeUInt32LE(state, offset);
  }
  return data;
}

function item(index) {
  const data = payload(index);
  return { data, digest: { hash: createHash('sha256').update(data).digest('hex'), sizeBytes: String(objectBytes) } };
}

// Every generated object is at most the CDC minimum length and has a
// distinct digest, so each object contributes one unique chunk and reference.
function sourceWork(objects, profile) {
  const audit = profile === 'inventory-tracked' || profile === 'fifo';
  const auditBytes = audit ? objects * objectBytes : 0;
  return {
    liveObjects: objects,
    uniqueChunks: objects,
    manifestReferences: objects,
    actionRows: 0,
    repairRows: 0,
    occupancyChunkRows: profile === 'inventory' ? objects : 0,
    auditObjectRows: audit ? objects : 0,
    auditChunkRows: audit ? objects : 0,
    auditManifestReferences: audit ? objects : 0,
    auditSegmentReadBytes: auditBytes,
    auditSha256InputBytes: 2 * auditBytes,
    retentionQueueRows: profile === 'fifo' ? objects : 0
  };
}

function corpus(objects) {
  const ledger = [];
  const digestList = createHash('sha256');
  for (let i = 0; i < objects; ++i) {
    const { digest } = item(i);
    ledger.push(digest);
    digestList.update(Buffer.from(digest.hash, 'hex'));
  }
  assert.equal(new Set(ledger.map(digest => digest.hash)).size, objects);
  return { ledger, corpusSha256: digestList.digest('hex') };
}

function modelRows() {
  for (const objects of counts) {
    const { corpusSha256 } = corpus(objects);
    for (const profile of Object.keys(PROFILES)) {
      console.log(JSON.stringify({
        workload: WORKLOAD, modelOnly: true, objects, objectBytes, corpusSha256, profile,
        sourceWork: sourceWork(objects, profile)
      }));
    }
  }
}

function startupIo(pid) {
  try {
    const entries = Object.fromEntries(readFileSync(`/proc/${pid}/io`, 'utf8').trim().split('\n')
      .map(line => line.split(': ')));
    const result = {};
    for (const name of ['rchar', 'syscr', 'read_bytes']) {
      if (!/^\d+$/.test(entries[name] ?? '')) return null;
      result[name] = entries[name];
    }
    return result;
  } catch (error) {
    if (['ENOENT', 'EACCES', 'EPERM', 'ESRCH'].includes(error.code)) return null;
    throw error;
  }
}

function verifyStartupPhases(line, profile) {
  assert.ok(Buffer.byteLength(line) <= 512, 'oversized owner startup record');
  const report = JSON.parse(line);
  assert.equal(report.event, 'forge_owner_startup');
  assert.equal(report.version, 1);
  const required = [
    'volume_open_ns', 'identity_ns', 'ownership_audit_ns', 'inventory_scan_ns',
    'retention_prepare_ns', 'grpc_bind_ns', 'inventory_bind_ns'
  ];
  assert.deepEqual(Object.keys(report).sort(), [...required, 'event', 'version', 'total_ns'].sort());
  const expected = [
    true,
    profile !== 'fifo',
    profile === 'inventory-tracked' || profile === 'fifo',
    profile === 'inventory',
    profile === 'fifo',
    true,
    Object.hasOwn(PROFILES[profile], 'FORGE_INVENTORY_PORT')
  ];
  const validTiming = key => {
    const value = report[key];
    assert.ok(Number.isSafeInteger(value) && value >= 0, `invalid timing for ${key}`);
    return value;
  };
  let sum = 0;
  for (const [i, phase] of required.entries()) {
    if (expected[i]) sum += validTiming(phase);
    else assert.equal(report[phase], null, `unexpected sample for ${phase}`);
  }
  assert.ok(validTiming('total_ns') >= sum, 'owner phases overlap or exceed total startup');
  return report;
}

function fileFootprint(dir) {
  const size = name => {
    const stat = statSync(join(dir, name), { bigint: true });
    return { lengthBytes: stat.size.toString(), allocatedBytes: (stat.blocks * 512n).toString() };
  };
  return { index: size('index.v1.redb'), segment: size('payload.v1.seg') };
}

async function within(promise, milliseconds, label) {
  let timer;
  try {
    return await Promise.race([promise, new Promise((_, reject) => {
      timer = setTimeout(() => reject(Error(label + ' timed out')), milliseconds);
    })]);
  } finally {
    clearTimeout(timer);
  }
}

async function benchmark(binary) {
  assert.equal(platform(), 'linux', 'live owner benchmark requires Linux');
  const grpc = (await import('@grpc/grpc-js')).default;
  const loader = (await import('@grpc/proto-loader')).default;
  const definitions = loader.loadSync('build/bazel/remote/execution/v2/remote_execution.proto', {
    includeDirs: [fileURLToPath(new URL('../proto/', import.meta.url))], longs: String, defaults: true
  });
  const { ContentAddressableStorage } = grpc.loadPackageDefinition(definitions).build.bazel.remote.execution.v2;
  const children = new Set();
  const kill = () => { for (const child of children) child.kill('SIGKILL'); };
  process.once('exit', kill);
  for (const name of ['SIGINT', 'SIGTERM']) process.once(name, () => process.exit(1));
  const abort = AbortSignal.timeout(240000);
  abort.addEventListener('abort', kill, { once: true });

  async function start(dir, profile, port = '0', observeIo = false) {
    abort.throwIfAborted();
    const phasesEnabled = observeIo && !values['no-owner-phases'];
    const env = { PATH: process.env.PATH, ...LIMITS, ...PROFILES[profile] };
    if (phasesEnabled) env.FORGE_OWNER_STARTUP_PHASES = '1';
    const started = now();
    const child = spawn(binary, [dir, port], {
      cwd: dir, env, stdio: ['ignore', 'pipe', 'pipe']
    });
    children.add(child);
    const closed = once(child, 'exit').then(status => ({ status, at: now() }))
      .finally(() => children.delete(child));
    const lines = createInterface({ input: child.stdout });
    const diagnostics = createInterface({ input: child.stderr });
    const diagnosticsDone = once(diagnostics, 'close');
    let phaseLine = '';
    let phaseRecords = 0;
    diagnostics.on('line', line => {
      if (line.includes('"forge_owner_startup"')) {
        if (phaseRecords++ === 0 && Buffer.byteLength(line) <= 512) phaseLine = line;
      } else {
        process.stderr.write(line + '\n');
      }
    });
    const terminate = async signal => {
      const dispatched = now();
      assert.ok(child.kill(signal), `failed to send ${signal}`);
      const { status, at } = await within(closed, 35000, signal + ' exit');
      assert.deepEqual(status, signal === 'SIGTERM' ? [0, null] : [null, 'SIGKILL']);
      return elapsed(dispatched, at);
    };
    try {
      const { line, socketAt } = await within(Promise.race([
        once(lines, 'line').then(([line]) => ({ line, socketAt: now() })),
        closed.then(({ status }) => { throw Error(`owner exited before listen (${status})`); })
      ]), 20000, profile + ' listen');
      const match = /^(127\.0\.0\.1:([1-9]\d{0,4}))(?: inventory=127\.0\.0\.1:[1-9]\d{0,4})?$/.exec(line);
      assert.ok(match, line);
      assert.equal(line.includes(' inventory='), Object.hasOwn(PROFILES[profile], 'FORGE_INVENTORY_PORT'));
      if (port !== '0') assert.equal(match[2], port);
      const io = observeIo ? startupIo(child.pid) : null;
      const client = new ContentAddressableStorage(match[1], grpc.credentials.createInsecure(),
        { 'grpc.enable_retries': 0, 'grpc.enable_http_proxy': 0 });
      const call = (method, body) => {
        abort.throwIfAborted();
        return promisify(client[method].bind(client))(
          { digestFunction: 1, ...body }, new grpc.Metadata({ waitForReady: true }),
          { deadline: Date.now() + 8000 });
      };
      return {
        port: match[2], call, started, socketAt, io,
        async stop(signal) {
          client.close();
          const durationNs = await terminate(signal);
          await within(diagnosticsDone, 5000, 'owner stderr drain');
          assert.equal(phaseRecords, phasesEnabled ? 1 : 0, 'unexpected owner startup record count');
          const ownerStartupPhases = phasesEnabled ? verifyStartupPhases(phaseLine, profile) : null;
          return { durationNs, ownerStartupPhases };
        }
      };
    } catch (error) {
      child.kill('SIGKILL');
      await closed.catch(() => {});
      throw error;
    } finally {
      lines.close();
      child.stdout.resume();
    }
  }

  async function checkedRead(owner, items) {
    const { responses } = await owner.call('batchReadBlobs', { digests: items.map(item => item.digest) });
    assert.equal(responses.length, items.length);
    for (const [i, reply] of responses.entries()) {
      assert.deepEqual(reply.digest, items[i].digest);
      assert.equal(reply.status?.code ?? grpc.status.OK, grpc.status.OK);
      assert.equal(reply.compressor, 0);
      assert.ok(items[i].data.equals(reply.data), 'reopened payload differs for ' + reply.digest.hash);
    }
  }

  async function runCell(profile, signal, trial, objects, { ledger, corpusSha256 }) {
    const dir = mkdtempSync(join(tmpdir(), 'forge-owner-restart-'));
    let owner;
    try {
      owner = await start(dir, profile);
      for (let offset = 0; offset < objects; offset += BATCH) {
        const manifests = ledger.slice(offset, offset + BATCH);
        const requests = manifests.map((digest, i) => ({ digest, data: payload(offset + i) }));
        const { responses } = await owner.call('batchUpdateBlobs', { requests });
        assert.equal(responses.length, requests.length);
        for (const [i, reply] of responses.entries()) {
          assert.deepEqual(reply.digest, requests[i].digest);
          assert.equal(reply.status?.code ?? grpc.status.OK, grpc.status.OK);
        }
      }
      const reboundPort = owner.port;
      const { durationNs: shutdownNs } = await owner.stop(signal);
      owner = undefined;
      const beforeRestart = fileFootprint(dir);
      assert.equal(beforeRestart.segment.lengthBytes, String(objects * objectBytes));
      // Prepare the probes before starting the clock. The measured wave
      // includes serialization, transport and byte comparisons.
      const probe = { digest: ledger[0], data: payload(0) };
      const hot = Array.from({ length: LANES * WAVES }, (_, i) => {
        const index = (i + 1) % objects;
        return { digest: ledger[index], data: payload(index) };
      });
      owner = await start(dir, profile, reboundPort, true);
      const dispatch = now();
      await checkedRead(owner, [probe]);
      const firstVerified = now();
      const waveNs = [];
      let phase = firstVerified;
      for (let wave = 0; wave < WAVES; ++wave) {
        await Promise.all(hot.slice(wave * LANES, (wave + 1) * LANES).map(item => checkedRead(owner, [item])));
        const end = now();
        waveNs.push(elapsed(phase, end));
        phase = end;
      }
      const auditStarted = now();
      for (let offset = 0; offset < objects; offset += BATCH) {
        await checkedRead(owner, ledger.slice(offset, offset + BATCH)
          .map((digest, i) => ({ digest, data: payload(offset + i) })));
      }
      const auditNs = elapsed(auditStarted);
      const afterAudit = fileFootprint(dir);
      assert.equal(afterAudit.segment.lengthBytes, String(objects * objectBytes));
      const { ownerStartupPhases } = await owner.stop('SIGTERM');
      const { started, socketAt, io } = owner;
      owner = undefined;
      return {
        workload: WORKLOAD, trial, profile, signal, objects, objectBytes, corpusSha256,
        logicalBytes: objects * objectBytes, sourceWork: sourceWork(objects, profile),
        ...LIMITS, shutdownNs,
        socketNs: elapsed(started, socketAt), readDispatchNs: elapsed(started, dispatch),
        firstVerifiedNs: elapsed(started, firstVerified),
        firstReadRpcNs: elapsed(dispatch, firstVerified),
        firstWaveVerifiedNs: elapsed(started, firstVerified) + waveNs[0],
        sustainedVerifiedNs: elapsed(started, phase), sustainedWindowNs: elapsed(firstVerified, phase),
        lanes: LANES, waves: WAVES, waveNs, startupIo: io, ownerStartupPhases,
        verifiedObjects: objects, verifiedBytes: objects * objectBytes, auditNs,
        beforeRestart, afterAudit
      };
    } finally {
      if (owner) await owner.stop('SIGKILL').catch(() => {});
      rmSync(dir, { force: true, recursive: true });
    }
  }

  const machine = {
    arch: arch(), kernel: release(), cpus: cpus().length, cpuModel: cpus()[0]?.model ?? null,
    memoryBytes: totalmem(), node: process.version,
    filesystemMagic: statfsSync(tmpdir(), { bigint: true }).type.toString(16)
  };
  const treatments = Object.keys(PROFILES).flatMap(profile => SHUTDOWNS.map(signal => ({ profile, signal })));
  for (let trial = 1; trial <= trials; ++trial) {
    const order = trial % 2 === 1 ? counts : counts.toReversed();
    for (const objects of order) {
      const seed = corpus(objects);
      const schedule = trial % 2 === 1 ? treatments : treatments.toReversed();
      for (const { profile, signal } of schedule) {
        const report = await runCell(profile, signal, trial, objects, seed);
        console.log(JSON.stringify({ ...report, binary: basename(binary), machine }));
      }
    }
  }
  assert.equal(children.size, 0);
  abort.removeEventListener('abort', kill);
  process.off('exit', kill);
}

if (values['model-only']) {
  assert.equal(positionals.length, 0, 'model-only does not take a binary');
  modelRows();
} else {
  assert.equal(positionals.length, 1, 'expected path to forge-service');
  await benchmark(resolve(positionals[0]));
}
