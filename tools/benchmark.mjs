import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, statfsSync, statSync } from 'node:fs';
import { cpus, platform, release, tmpdir, totalmem } from 'node:os';
import { join } from 'node:path';
import { createHash } from 'node:crypto';
import { result, availableAction } from '../src/actions.mjs';
import { Store, digest } from '../src/store.mjs';
import { sample, delta } from './metrics.mjs';
import { audit } from './audit.mjs';

const ci = process.argv.includes('--ci');
const seed = 42;
const MiB = 1024 ** 2;
const cap = MiB;
const root = mkdtempSync(join(tmpdir(), 'forge-bench-'));

function fixtures() {
  let state = seed;
  function random(size) {
    const data = Buffer.alloc(size);
    for (let i = 0; i < size; i++) {
      state = (Math.imul(1664525, state) + 1013904223) >>> 0;
      data[i] = state >>> 24;
    }
    return data;
  }
  const lib = random(8 * MiB);
  const edited = Buffer.concat([Buffer.from('!'), lib]);
  const known = [lib, edited, edited, Buffer.alloc(MiB, 7)];
  const unrelated = [random(MiB), random(MiB), ...Array.from({length:32}, () => random(64))];
  const pressure = Array.from({length:112}, () => random(60 * 1024));
  let compiler = null;
  try {
    compiler = execFileSync('cc', ['--version'], {encoding:'utf8'}).split(/\r?\n/)[0];
  } catch (error) {
    if (error.code !== 'ENOENT') throw error;
  }
  if (compiler) {
    const object = join(root, 'fixture.o');
    execFileSync('cc', ['-O2', '-x', 'c', '-c', '-', '-o', object], {
      input:'int total(int x, int y) { return x + y; }\n'
    });
    unrelated.push(readFileSync(object));
  }
  const output = {hash:digest(pressure[0]), sizeBytes:String(pressure[0].length)};
  const actionBytes = result.serialize({outputFiles:[{path:'lib.o', digest:output}]});
  const cas = data => ({kind:'cas', key:digest(data), data});
  return {
    known:known.map(cas), unrelated:unrelated.map(cas), pressure:pressure.map(cas),
    action:{kind:'ac', key:digest('build'), data:actionBytes},
    compiler
  };
}

function latency(samples) {
  samples.sort((a,b) => a-b);
  const n = samples.length;
  const percentile = p => n ? Number(samples[Math.ceil(n*p)-1].toFixed(4)) : null;
  return {n, p50:percentile(.5), p95:percentile(.95), p99:percentile(.99), insufficient:n<100};
}

// Probe outside each measured interval. File lengths measure footprint, never write traffic.
function snapshot(db, file) {
  const inventory = db.inventory();
  assert.ok(inventory.uniqueBytes <= inventory.maxBytes);
  audit(file, inventory);
  const files = [file, file+'-wal', file+'-shm'].map(path => statSync(path));
  const allocatedBytes = process.platform === 'linux'
    ? files.reduce((sum, file) => sum + file.blocks * 512, 0) : null;
  return {inventory, writes:db.writes(), sizes:files.map(f => f.size), allocatedBytes};
}

function phase(db, file, run) {
  const before = snapshot(db, file);
  const reads = [], puts = [];
  const probes = {cas:{hits:0, misses:0}, ac:{hits:0, misses:0}};
  const requests = createHash('sha256');
  const operations = createHash('sha256');
  let inputBytes = 0;
  function put({kind,key,data}, repair = false) {
    const start = performance.now();
    db.put(kind,key,data);
    puts.push(performance.now()-start);
    const op = JSON.stringify(['put',kind,key,kind === 'cas' ? key : digest(data)]);
    operations.update(op);
    if (!repair) requests.update(op);
    inputBytes += data.length;
  }
  function get({kind,key,data}) {
    const start = performance.now();
    const value = db.get(kind,key);
    if (kind === 'ac' && value !== null) assert.ok(availableAction(db,value), 'stale action');
    reads.push(performance.now()-start);
    requests.update(JSON.stringify(['get',kind,key]));
    operations.update(JSON.stringify(['get',kind,key,value !== null]));
    if (value === null) {
      probes[kind].misses++;
      return false;
    }
    assert.ok(value.equals(data), 'wrong bytes for '+key);
    probes[kind].hits++;
    return true;
  }
  const initial = sample();
  const start = performance.now();
  run(blob => put(blob),get,blob => put(blob,true));
  const ms = performance.now()-start;
  const resources = delta(initial, sample());
  const {inventory, writes, sizes, allocatedBytes} = snapshot(db, file);
  const {logical, uniqueBytes, chunks, evictions} = inventory;
  const admitted = inventory.inserted - before.inventory.inserted;
  const payloadBytes = writes.payloadBytes - before.writes.payloadBytes;
  const refreshBytes = writes.refreshBytes - before.writes.refreshBytes;
  assert.equal(refreshBytes, 0);
  assert.equal(payloadBytes, admitted);
  for (const counts of Object.values(probes)) {
    const n = counts.hits + counts.misses;
    counts.hitRate = n ? counts.hits/n : null;
  }
  const [dbBytes, walBytes, shmBytes] = sizes;
  return {
    resources, allocatedBytes, requestHash:requests.digest('hex'),
    operationHash:operations.digest('hex'),
    ms:+ms.toFixed(3), readMs:latency(reads), putMs:latency(puts), ...probes,
    logical, uniqueBytes, chunks, savings:logical ? 1-uniqueBytes/logical : null,
    dbBytes, walBytes, shmBytes, evictions:evictions-before.inventory.evictions,
    metadataBytes:inventory.metadataBytes, invalidations:inventory.invalidations-before.inventory.invalidations,
    inputBytes, admitted, payloadBytes, refreshBytes,
    payloadWriteRatio:admitted ? payloadBytes/admitted : null
  };
}

function trial(mode, round, trace) {
  const result = {mode, round, close:{}};
  for (const name of ['known', 'unrelated', 'pressure']) {
    const file = join(root, 'cache.db');
    const maxBytes = name === 'pressure' ? cap : 24*MiB;
    const db = new Store(file, {mode,maxBytes});
    try {
      if (name !== 'pressure') {
        result[name] = phase(db,file,(put,get) => {
          trace[name].forEach(put);
          for (const blob of trace[name]) assert.ok(get(blob));
        });
        if (mode === 'whole' || name === 'unrelated') assert.equal(result[name].savings,0);
        else assert.ok(result.known.savings > .4);
        continue;
      }
      const {pressure, action} = trace;
      const hot = pressure.slice(0,2);
      result.warm = phase(db,file,put => {
        pressure.slice(0,16).forEach(put);
        put(action);
      });
      assert.ok(result.warm.uniqueBytes >= .9*cap);
      const initial = db.writes();
      const checksum = () => [file,file+'-wal'].map(f => digest(readFileSync(f)));
      const hashes = checksum();
      result.readOnly = phase(db,file,(_,get) => {
        for (let i=0; i<64; i++) {
          for (const blob of hot) assert.ok(get(blob));
          assert.ok(get(action));
        }
      });
      assert.deepEqual(db.writes(),initial);
      assert.deepEqual(checksum(),hashes);
      let rebuilds = 0, repairs = 0;
      result.mixed = phase(db,file,(put,get,repair) => {
        for (const cold of pressure.slice(16)) {
          put(cold);
          const hit = get(action);
          for (const blob of hot) {
            if (get(blob)) continue;
            assert.ok(!hit || blob !== hot[0], 'stale action');
            repair(blob);
            rebuilds++;
          }
          if (!hit) {
            repair(action);
            repairs++;
          }
        }
      });
      Object.assign(result.mixed,{rebuilds, repairs});
      assert.ok(result.mixed.admitted >= 5*cap);
      assert.ok(repairs > 0);
      assert.equal(result.mixed.invalidations, repairs);
    } finally {
      const beforeClose = sample();
      db.close();
      result.close[name] = delta(beforeClose, sample());
      rmSync(file);
    }
  }
  return result;
}

function range(values) {
  values.sort((a,b) => a-b);
  return {min:values[0], median:values[Math.floor(values.length/2)], max:values.at(-1)};
}

function summarize(trials) {
  const summary = {};
  for (const mode of ['whole','cdc']) {
    summary[mode] = {};
    for (const name of ['known','unrelated','warm','readOnly','mixed']) {
      const phases = trials.filter(t => t.mode === mode).map(t => t[name]);
      const stats = {ms:range(phases.map(p => p.ms))};
      for (const op of ['readMs','putMs']) {
        if (!phases[0][op].n) continue;
        for (const p of ['p50','p95','p99']) stats[op+'_'+p] = range(phases.map(row => row[op][p]));
      }
      summary[mode][name] = stats;
    }
  }
  return summary;
}

try {
  const trace = fixtures();
  const git = (...args) => execFileSync('git',args,{encoding:'utf8'}).trim();
  const environment = {
    sha:git('rev-parse','HEAD'), dirty:!!git('status','--porcelain'),
    runner:'assume shared, no isolated device counters', os:platform()+' '+release(),
    cpu:cpus()[0]?.model, ramBytes:totalmem(), filesystemType:statfsSync(root).type,
    node:process.version, sqlite:process.versions.sqlite, compiler:trace.compiler,
    compilerObject:trace.compiler ? trace.unrelated.at(-1).key : null,
    command:'node tools/benchmark.mjs'+(ci?' --ci':''), concurrency:1, journal:'WAL, FULL',
    hostWrites:null, metadataWrites:null, journalWrites:null, maintenanceWrites:null
  };
  const trials = [];
  for (let round=1; round <= (ci ? 1 : 5); round++) {
    const order = round%2 ? ['whole','cdc'] : ['cdc','whole'];
    for (const mode of order) trials.push(trial(mode,round,trace));
  }
  // Seed 42, 96 cold puts each followed by an action and two hot probes.
  assert.equal(trials[0].mixed.requestHash, 'd84e01c8508428436e0e4540ff91fbf011dca354215eadefe689b1f3f994bfae');
  // Repairs are response-driven. Compare ordered operations and outcomes before pooling any timings.
  // Both modes must see the same misses on this deliberately incompressible trace.
  for (const trial of trials) {
    for (const name of ['known','unrelated','warm','readOnly','mixed']) {
      assert.equal(trial[name].requestHash, trials[0][name].requestHash);
    }
    const {mixed} = trial;
    assert.equal(mixed.operationHash, trials[0].mixed.operationHash);
    assert.deepEqual(mixed.cas, trials[0].mixed.cas);
    assert.deepEqual(mixed.ac, trials[0].mixed.ac);
    assert.equal(mixed.inputBytes, trials[0].mixed.inputBytes);
  }
  console.log(JSON.stringify({
    version:2, seed, environment, pressureCap:cap, otherCap:24*MiB,
    warmup:'16 x 60 KiB plus 1 AC, then 64 read cycles before pressure. Other cases start empty.',
    trials, summary:summarize(trials)
  }));
} finally {
  rmSync(root,{recursive:true,force:true});
}
