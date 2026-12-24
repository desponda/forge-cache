import { startGrpc } from './grpc.mjs';
import { Store } from './store.mjs';
import { createServer } from './http.mjs';

const limit=process.env.FORGE_MAX_BYTES;
if (limit!==undefined && !/^\d+$/.test(limit)) throw RangeError('Expected FORGE_MAX_BYTES in bytes');
const db = new Store(process.argv[2] ?? 'forge.db', {
  maxBytes:limit===undefined ? undefined : Number(limit)
});
const rpc = await startGrpc(db,Number(process.argv[4] ?? 9092));
console.log('Forge listening on grpc://127.0.0.1:'+rpc.port);
const server = createServer(db);
server.listen(Number(process.argv[3] ?? 9091),'127.0.0.1',()=>{
  console.log('Forge listening on http://127.0.0.1:'+server.address().port);
});
for (const signal of ['SIGINT','SIGTERM']) process.once(signal,()=>{
  rpc.server.forceShutdown(); server.close(()=>db.close());
});
