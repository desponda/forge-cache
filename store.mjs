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

export class Store {
  #db;
  #queries = new Map();
  constructor(path) {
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
      INSERT OR IGNORE INTO counters VALUES(1,0,0);
    `);
  }
  #sql(q) {
    if (!this.#queries.has(q)) this.#queries.set(q,this.#db.prepare(q));
    return this.#queries.get(q);
  }
  #transaction(fn,write=false) {
    this.#db.exec(write ? 'BEGIN IMMEDIATE' : 'BEGIN');
    try {
      const value = fn();
      this.#db.exec('COMMIT');
      return value;
    } catch(e) {
      this.#db.exec('ROLLBACK');
      throw e;
    }
  }
  put(kind,key,data) {
    const hash = digest(data);
    if (kind === 'cas' && key !== hash)
      throw Object.assign(new Error('Digest mismatch'),{code:'DIGEST'});
    if (!['cas','ac'].includes(kind) || !/^[a-f0-9]{64}$/.test(key)) throw Error('Invalid key');
    this.#transaction(()=>{
      const old = this.#sql('SELECT id,hash FROM objects WHERE kind=? AND key=?').get(kind,key);
      if (old?.hash === hash) return;
      const id = this.#sql(`INSERT INTO objects(kind,key,hash,bytes,created) VALUES(?,?,?,?,?)
        ON CONFLICT(kind,key) DO UPDATE SET hash=excluded.hash,bytes=excluded.bytes,
        created=excluded.created RETURNING id`).get(kind,key,hash,data.length,Date.now()).id;
      const prior = old ? this.#sql('SELECT DISTINCT chunk FROM parts WHERE obj=?').all(id) : [];
      if (old) this.#sql('DELETE FROM parts WHERE obj=?').run(id);
      let seq=0, added=0;
      for (const part of split(data)) {
        const chunk = part.length === data.length ? hash : digest(part);
        if (!this.#sql('SELECT 1 FROM chunks WHERE id=?').get(chunk)) {
          this.#sql('INSERT INTO chunks VALUES(?,?)').run(chunk,part);
          added += part.length;
        }
        this.#sql('INSERT INTO parts VALUES(?,?,?)').run(id,seq++,chunk);
      }
      for (const {chunk} of prior)
        this.#sql('DELETE FROM chunks WHERE id=? AND NOT EXISTS(SELECT 1 FROM parts WHERE chunk=?)').run(chunk,chunk);
      this.#sql('UPDATE counters SET revision=revision+1,inserted=inserted+?').run(added);
    },true);
  }
  hasBlob(key,bytes) {
    return !!this.#sql("SELECT 1 FROM objects WHERE kind='cas' AND key=? AND bytes=?").get(key,bytes);
  }
  get(kind,key) {
    return this.#transaction(()=>{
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
      return result;
    });
  }
  inventory() {
    return this.#transaction(()=>{
      const objects = this.#sql(`SELECT kind,key,hash,bytes,created,
        (SELECT count(*) FROM parts WHERE obj=o.id) AS parts
        FROM objects o ORDER BY created DESC,id DESC`).all();
      return {...this.#sql('SELECT revision,inserted FROM counters').get(),
        ...this.#sql('SELECT count(*) AS chunks,coalesce(sum(length(data)),0) AS uniqueBytes FROM chunks').get(),
        logical:objects.reduce((n,o)=>n+o.bytes,0),objects};
    });
  }
  close() { this.#db.close(); }
}
