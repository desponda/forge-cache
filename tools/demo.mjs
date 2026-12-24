import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Store, digest } from '../src/store.mjs';
import { audit } from './audit.mjs';

const dir=mkdtempSync(join(tmpdir(),'forge-demo-'));
const file=join(dir,'build.db');
const open=()=>new Store(file,{maxBytes:3*65536});
const library=Buffer.alloc(65536,42);
const key=digest(library);
let db=open();
function show(step) {
  const snapshot=db.inventory();
  audit(file,snapshot);
  const {revision,maxBytes,uniqueBytes,evictions,objects}=snapshot;
  console.log({step,revision,maxBytes,uniqueBytes,evictions,
    live:objects.map(o=>o.key===key?'library':o.key.slice(0,8))});
}
try {
  db.put('cas',key,library);
  show('library');
  for (let i=1;i<=6;i++) {
    const before=db.writes();
    assert.deepEqual(db.get('cas',key),library);
    assert.deepEqual(db.writes(),before);
    const output=Buffer.alloc(65536,i);
    db.put('cas',digest(output),output);
    show('build '+i);
  }
  assert.equal(db.inventory().evictions,4);
  db.close();
  db=open();
  assert.deepEqual(db.get('cas',key),library);
  show('verified after restart');
} finally {
  db.close();
  rmSync(dir,{recursive:true,force:true});
}
