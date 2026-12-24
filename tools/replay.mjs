import { Store,digest } from '../src/store.mjs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { mkdtempSync,readFileSync,rmSync } from 'node:fs';
import assert from 'node:assert/strict';
import { performance } from 'node:perf_hooks';

const dir=mkdtempSync(join(tmpdir(),'forge-replay-'));
const file=join(dir,'replay.db');
const snapshot=()=>[file,file+'-wal'].map(path=>digest(readFileSync(path)));
let db=new Store(file);
try {
  const a=Buffer.alloc(8*1024*1024);
  let seed=42;
  for (let i=0;i<a.length;i++) {
    seed=(Math.imul(1664525,seed)+1013904223)>>>0;
    a[i]=seed>>>24;
  }
  const b=Buffer.concat([Buffer.from('!'),a]);
  for (const blob of [a,b,b]) db.put('cas',digest(blob),blob);
  const {logical,uniqueBytes,chunks,revision}=db.inventory();
  assert.equal(revision,2);
  assert.ok(uniqueBytes-a.length<512*1024);
  db.close();
  db=new Store(file);
  const key=digest(b);
  assert.deepEqual(db.get('cas',key),b);
  const before=snapshot();
  const start=performance.now();
  for(let i=0;i<64;i++) assert.ok(db.get('cas',key).equals(b));
  const seconds=(performance.now()-start)/1000;
  assert.deepEqual(snapshot(),before);
  console.log({logical,uniqueBytes,chunks,incrementalBytes:uniqueBytes-a.length,
    reads:64,dbAndWalUnchanged:true,verifiedMiBPerSecond:Math.round(512/seconds)});
} finally {
  db.close();
  rmSync(dir,{recursive:true,force:true});
}
