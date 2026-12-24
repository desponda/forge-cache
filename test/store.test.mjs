import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { Store, digest } from '../src/store.mjs';

function fixture(t) {
  const dir=mkdtempSync(join(tmpdir(),'forge-'));
  const file=join(dir,'cache.db');
  const db=new Store(file);
  t.after(()=>{ db.close(); rmSync(dir,{recursive:true,force:true}); });
  return {db,file};
}

test('replacement collects only unshared chunks, including repeated references', t=>{
  const {db}=fixture(t);
  const block=Buffer.alloc(262144,7), key=digest('action');
  db.put('cas',digest(block),block);
  db.put('ac',key,Buffer.concat([block,block,Buffer.from('old')]));
  db.put('ac',key,Buffer.from('new'));
  assert.equal(db.inventory().uniqueBytes,block.length+3);
  assert.deepEqual(db.get('cas',digest(block)),block);
  assert.equal(db.get('ac',key).toString(),'new');
});

test('empty CAS, duplicate writes and independent namespaces survive reopening',t=>{
  const {db,file}=fixture(t);
  const data=Buffer.alloc(0), key=digest(data);
  db.put('cas',key,data);
  db.put('cas',key,data);
  db.put('ac',key,Buffer.from('value'));
  const second=new Store(file);
  try {
    assert.equal(second.inventory().revision,2);
    assert.deepEqual(second.get('cas',key),data);
    assert.equal(second.get('ac',key).toString(),'value');
  } finally { second.close(); }
});

test('failed manifest insertion rolls back replacement and allocations',t=>{
  const {db,file}=fixture(t);
  const key=digest('action');
  db.put('ac',key,Buffer.from('stable'));
  const before=db.inventory();
  const fault=new DatabaseSync(file);
  fault.exec("CREATE TRIGGER fail BEFORE INSERT ON parts BEGIN SELECT RAISE(ABORT,'fault'); END");
  fault.close();
  assert.throws(()=>db.put('ac',key,Buffer.from('changed')),/fault/);
  assert.deepEqual(db.inventory(),before);
  assert.equal(db.get('ac',key).toString(),'stable');
});

test('corrupt content is never returned',t=>{
  const {db,file}=fixture(t);
  const data=Buffer.from('test'), key=digest(data);
  db.put('cas',key,data);
  const fault=new DatabaseSync(file);
  fault.exec('UPDATE chunks SET data=zeroblob(4)');
  fault.close();
  assert.throws(()=>db.get('cas',key),/Corrupt/);
});

test('a corrupt CAS index cannot redirect a read to another valid object',t=>{
  const {db,file}=fixture(t);
  const bytes=Buffer.from('valid'), wrong=digest('wrong');
  db.put('cas',digest(bytes),bytes);
  const fault=new DatabaseSync(file);
  fault.prepare('UPDATE objects SET key=?').run(wrong);
  fault.close();
  assert.throws(()=>db.get('cas',wrong),/Corrupt/);
});
