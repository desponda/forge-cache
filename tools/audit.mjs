import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import { createHash } from 'node:crypto';

// Use a separate read-only snapshot. Never trust the store's read path or
// its aggregate SQL to establish reachability, ordering or byte counts.
export function audit(file, inventory) {
  const db=new DatabaseSync(file,{readOnly:true});
  try {
    db.exec('BEGIN');
    const {revision,inserted}=db.prepare('SELECT revision,inserted FROM counters').get();
    assert.equal(revision,inventory.revision);
    assert.equal(inserted,inventory.inserted);
    assert.deepEqual(db.prepare('PRAGMA foreign_key_check').all(),[]);
    const unseen=new Map(inventory.objects.map(o=>[o.kind+o.key,o]));
    assert.equal(unseen.size,inventory.objects.length);
    const seen=new Set();
    let logical=0, unique=0, partCount=0;
    const parts=db.prepare('SELECT seq,chunk,data FROM parts JOIN chunks ON chunks.id=chunk WHERE obj=? ORDER BY seq');
    for (const row of db.prepare('SELECT * FROM objects').iterate()) {
      const key=row.kind+row.key;
      const hash=createHash('sha256');
      let bytes=0, count=0;
      for (const part of parts.iterate(row.id)) {
        assert.equal(part.seq,count++);
        hash.update(part.data);
        bytes+=part.data.length;
        if (!seen.has(part.chunk)) {
          assert.equal(createHash('sha256').update(part.data).digest('hex'),part.chunk);
          unique+=part.data.length;
          seen.add(part.chunk);
        }
      }
      assert.equal(hash.digest('hex'),row.hash);
      if (row.kind==='cas') assert.equal(row.key,row.hash);
      assert.equal(bytes,row.bytes);
      const {id,...object}=row;
      assert.deepEqual({...unseen.get(key)},{...object,parts:count});
      unseen.delete(key);
      logical+=bytes;
      partCount+=count;
    }
    assert.equal(unseen.size,0);
    assert.equal(db.prepare('SELECT count(*) AS n FROM chunks').get().n,seen.size);
    assert.equal(inventory.chunks,seen.size);
    assert.equal(inventory.logical,logical);
    assert.equal(inventory.uniqueBytes,unique);
    assert.equal(inventory.sharedBytes,logical-unique);
    assert.equal(partCount,inventory.partCount);
    assert.ok(partCount<=inventory.maxParts);
    assert.ok(inventory.objects.length<=inventory.maxObjects);
    assert.ok(unique<=inventory.maxBytes);
  } finally { db.close(); }
}
