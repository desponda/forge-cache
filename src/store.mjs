import { createHash } from 'node:crypto';
import { DatabaseSync } from 'node:sqlite';

export const digest = data => createHash('sha256').update(data).digest('hex');

// Gear rolling hash. The low 32 bits forget preceding bytes after 32 shifts.
// Stable table and boundaries for v1. This is internal CDC, not REAPI FastCDC.
const gear = Uint32Array.from({length:256}, (_,i) =>
  createHash('sha256').update(Buffer.from([i])).digest().readUInt32LE());
export function* split(data) {
  let start = 0;
  while (start < data.length) {
    const limit = Math.min(start + 262144, data.length);
    let end = Math.min(start + 16384, limit), h = 0;
    while (end < limit) {
      h = (h * 2 + gear[data[end++]]) >>> 0;
      if ((h & 65535) === 0) break;
    }
    yield data.subarray(start,end);
    start = end;
  }
}

const capacityError = () => Object.assign(RangeError('Cache quota exceeded'),{code:'QUOTA'});

export class Store {
  #db;
  #queries = new Map();
  #maxBytes;
  #maxObjects;
  #maxParts;
  #committed;
  #mode;
  #recent = new Map();
  #admitting=false;
  #writes = {payloadBytes:0, refreshBytes:0, mutations:0};
  constructor(path, {maxBytes=1024**3, maxObjects=65536, maxParts=262144, mode='cdc'}={}) {
    if (!Number.isSafeInteger(maxBytes) || maxBytes<0) throw RangeError('Invalid payload budget');
    if (!['cdc','whole'].includes(mode)) throw Error('Invalid storage mode');
    if (!Number.isSafeInteger(maxObjects) || maxObjects<0) throw RangeError('Invalid object budget');
    if (!Number.isSafeInteger(maxParts) || maxParts<0) throw RangeError('Invalid part budget');
    this.#maxObjects=maxObjects;
    this.#maxParts=maxParts;
    this.#maxBytes=maxBytes;
    this.#mode=mode;
    this.#db = new DatabaseSync(path);
    this.#db.exec(`
      PRAGMA busy_timeout=5000;
      PRAGMA journal_mode=WAL;
      PRAGMA synchronous=FULL;
      PRAGMA foreign_keys=ON;
      CREATE TABLE IF NOT EXISTS chunks(id TEXT PRIMARY KEY, data BLOB NOT NULL);
      CREATE TABLE IF NOT EXISTS objects(
        id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT NOT NULL, key TEXT NOT NULL,
        hash TEXT NOT NULL, bytes INTEGER NOT NULL, created INTEGER NOT NULL, UNIQUE(kind,key));
      CREATE TABLE IF NOT EXISTS parts(
        obj INTEGER REFERENCES objects ON DELETE CASCADE, seq INTEGER,
        chunk TEXT REFERENCES chunks, PRIMARY KEY(obj,seq)) WITHOUT ROWID;
      CREATE INDEX IF NOT EXISTS owners ON parts(chunk,obj);
      CREATE TABLE IF NOT EXISTS counters(
        singleton INTEGER PRIMARY KEY CHECK(singleton=1), revision INTEGER, inserted INTEGER);
      CREATE TABLE IF NOT EXISTS policy(
        singleton INTEGER PRIMARY KEY CHECK(singleton=1), evictions INTEGER, invalidations INTEGER);
      INSERT OR IGNORE INTO policy VALUES(1,0,0);
      INSERT OR IGNORE INTO counters VALUES(1,0,0);
    `);
    if (!this.#fits(this.#usage())) {
      this.close();
      throw RangeError('Existing cache exceeds budget');
    }
    // Observe actual payload statements, including rolled-back attempts.
    this.#db.function('observe_write', bytes=>{
      this.#writes.payloadBytes+=bytes;
      if (!this.#admitting) this.#writes.refreshBytes+=bytes;
      return 0;
    });
    this.#db.exec(`
      CREATE TEMP TRIGGER observe_insert AFTER INSERT ON chunks
        BEGIN SELECT observe_write(length(new.data)); END;
      CREATE TEMP TRIGGER observe_update AFTER UPDATE OF data ON chunks
        BEGIN SELECT observe_write(length(new.data)); END;
    `);
  }
  writes() { return {...this.#writes}; }
  #touch(id) {
    this.#recent.delete(id);
    this.#recent.set(id,true);
    if (this.#recent.size>4096) this.#recent.delete(this.#recent.keys().next().value);
  }
  #usage() {
    return this.#sql(`SELECT
      (SELECT count(*) FROM objects) AS objects,
      (SELECT count(*) FROM parts) AS parts,
      coalesce(sum(length(data)),0) AS bytes FROM chunks`).get();
  }
  #fits(usage) {
    return usage.bytes<=this.#maxBytes && usage.objects<=this.#maxObjects && usage.parts<=this.#maxParts;
  }
  #freeOrphan(chunk) {
    const freed=this.#sql(`DELETE FROM chunks WHERE id=?
      AND NOT EXISTS(SELECT 1 FROM parts WHERE chunk=?)
      RETURNING length(data) AS bytes`).get(chunk,chunk);
    return freed?.bytes ?? 0;
  }
  #trim(id,kind,usage) {
    const victims=new Set();
    let invalidations=0;
    if (this.#fits(usage)) return victims;
    const rank=new Map([...this.#recent.keys()].map((id,i)=>[id,i]));
    const rows=this.#sql('SELECT id,kind FROM objects WHERE id<>? ORDER BY id').all(id);
    rows.sort((a,b)=>(rank.get(a.id)??-1)-(rank.get(b.id)??-1));
    const remove=row=>{
      const parts=this.#sql('SELECT chunk,count(*) AS refs FROM parts WHERE obj=? GROUP BY chunk').all(row.id);
      this.#sql('DELETE FROM objects WHERE id=?').run(row.id);
      usage.objects--;
      for (const {chunk,refs} of parts) {
        usage.parts-=refs;
        usage.bytes-=this.#freeOrphan(chunk);
      }
      victims.add(row.id);
    };
    let clearedActions=false;
    for (const row of rows) {
      if (victims.has(row.id) || (kind==='ac' && row.kind==='cas')) continue;
      remove(row);
      // Invalidate even opaque actions before publishing any CAS loss.
      if (row.kind==='cas' && !clearedActions) {
        clearedActions=true;
        for (const action of rows) {
          if (action.kind==='ac' && !victims.has(action.id)) {
            remove(action);
            invalidations++;
          }
        }
      }
      if (this.#fits(usage)) break;
    }
    if (!this.#fits(usage)) throw capacityError();
    const actual=this.#usage();
    if (actual.bytes!==usage.bytes || actual.parts!==usage.parts || actual.objects!==usage.objects)
      throw Error('Eviction accounting mismatch');
    this.#sql('UPDATE policy SET evictions=evictions+?,invalidations=invalidations+?')
      .run(victims.size,invalidations);
    return victims;
  }
  #sql(q) {
    if (!this.#queries.has(q)) this.#queries.set(q,this.#db.prepare(q));
    return this.#queries.get(q);
  }
  #transaction(fn,write=false) {
    this.#db.exec(write ? 'BEGIN IMMEDIATE' : 'BEGIN');
    try {
      this.#admitting=write;
      const value = fn();
      this.#db.exec('COMMIT');
      return value;
    } catch(e) {
      if (this.#db.isTransaction) this.#db.exec('ROLLBACK');
      throw e;
    } finally { this.#admitting=false; }
  }
  put(kind,key,data) {
    const hash = digest(data);
    if (kind === 'cas' && key !== hash)
      throw Object.assign(new Error('Digest mismatch'),{code:'DIGEST'});
    if (!['cas','ac'].includes(kind) || !/^[a-f0-9]{64}$/.test(key)) throw Error('Invalid key');
    if (this.#maxObjects===0 || data.length>this.#maxBytes) throw capacityError();
    const change=this.#transaction(()=>{
      const old = this.#sql('SELECT id,hash FROM objects WHERE kind=? AND key=?').get(kind,key);
      if (old?.hash === hash) return {id:old.id};
      // BEGIN IMMEDIATE excludes concurrent writers until commit. Recount after
      // another connection commits and only publish this copy after COMMIT.
      const version=this.#sql('PRAGMA data_version').get().data_version;
      const usage=this.#committed?.version===version ? {...this.#committed} : {...this.#usage(),version};
      const id = this.#sql(`INSERT INTO objects(kind,key,hash,bytes,created) VALUES(?,?,?,?,?)
        ON CONFLICT(kind,key) DO UPDATE SET hash=excluded.hash,bytes=excluded.bytes,
        created=excluded.created RETURNING id`).get(kind,key,hash,data.length,Date.now()).id;
      const prior = old ? this.#sql('SELECT DISTINCT chunk FROM parts WHERE obj=?').all(id) : [];
      if (old) usage.parts-=this.#sql('DELETE FROM parts WHERE obj=?').run(id).changes;
      else usage.objects++;
      let seq=0, added=0;
      const parts=this.#mode==='whole' && data.length ? [data] : split(data);
      for (const part of parts) {
        if (seq>=this.#maxParts) throw capacityError();
        const chunk = part.length === data.length ? hash : digest(part);
        if (!this.#sql('SELECT 1 FROM chunks WHERE id=?').get(chunk)) {
          this.#sql('INSERT INTO chunks VALUES(?,?)').run(chunk,part);
          added += part.length;
        }
        this.#sql('INSERT INTO parts VALUES(?,?,?)').run(id,seq++,chunk);
      }
      usage.parts+=seq;
      usage.bytes+=added;
      for (const {chunk} of prior) {
        usage.bytes-=this.#freeOrphan(chunk);
      }
      const victims=this.#trim(id,kind,usage);
      this.#sql('UPDATE counters SET revision=revision+1,inserted=inserted+?').run(added);
      return {id,victims,usage};
    },true);
    if (change.victims) {
      this.#committed=change.usage;
      this.#writes.mutations++;
      for (const id of change.victims) this.#recent.delete(id);
    }
    this.#touch(change.id);
  }
  hasBlob(key,bytes) {
    return !!this.#sql("SELECT 1 FROM objects WHERE kind='cas' AND key=? AND bytes=?").get(key,bytes);
  }
  get(kind,key,{promote=true,validate}={}) {
    const hit=this.#transaction(()=>{
      const row = this.#sql('SELECT * FROM objects WHERE kind=? AND key=?').get(kind,key);
      if (!row) return null;
      const result = Buffer.alloc(row.bytes);
      let offset=0;
      for (const {data} of this.#sql(`SELECT data FROM parts JOIN chunks ON chunk=chunks.id
          WHERE obj=? ORDER BY seq`).iterate(row.id)) {
        result.set(data,offset);
        offset += data.length;
      }
      if ((kind === 'cas' && row.hash !== key) || offset !== row.bytes || digest(result)!==row.hash) throw Error('Corrupt cache entry');
      return {id:row.id,result};
    });
    if (!hit || (validate && !validate(hit.result))) return null;
    if (promote) this.#touch(hit.id);
    return hit.result;
  }
  inventory() {
    return this.#transaction(()=>{
      const objects = this.#sql(`SELECT kind,key,hash,bytes,created,
        (SELECT count(*) FROM parts WHERE obj=o.id) AS parts
        FROM objects o ORDER BY created DESC,id DESC`).all();
      const logical=objects.reduce((n,o)=>n+o.bytes,0);
      const {chunks,uniqueBytes}=this.#sql('SELECT count(*) AS chunks,coalesce(sum(length(data)),0) AS uniqueBytes FROM chunks').get();
      const {records}=this.#sql("SELECT sum(payload) AS records FROM dbstat WHERE name<>'sqlite_schema'").get();
      return {chunks,uniqueBytes,metadataBytes:records-uniqueBytes,logical,
        maxObjects:this.#maxObjects, maxParts:this.#maxParts,
        partCount:objects.reduce((n,o)=>n+o.parts,0),
        maxBytes:this.#maxBytes, sharedBytes:logical-uniqueBytes,
        provenance:'unknown', ...this.#sql('SELECT evictions,invalidations FROM policy').get(),
        ...this.#sql('SELECT revision,inserted FROM counters').get(),
        objects};
    });
  }
  close() { this.#db.close(); }
}
