import { Store } from '../src/store.mjs';
import { startGrpc } from '../src/grpc.mjs';
import { writeFileSync } from 'node:fs';

const db = new Store('cache.db', {maxBytes:1024 ** 2});
const {server} = await startGrpc(db,8980);
process.once('SIGTERM', () => {
  server.forceShutdown();
  writeFileSync('writes.json',JSON.stringify(db.writes()));
  db.close();
});
