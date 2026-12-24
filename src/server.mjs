import { startGrpc } from './grpc.mjs';
import { Store } from './store.mjs';
import { createServer } from './http.mjs';

function limit(name) {
  const value=process.env[name];
  if (value===undefined) return undefined;
  if (!/^\d+$/.test(value) || !Number.isSafeInteger(Number(value)))
    throw RangeError('Expected a nonnegative safe integer for '+name);
  return Number(value);
}
const db = new Store(process.argv[2] ?? 'forge.db', {
  maxBytes:limit('FORGE_MAX_BYTES'),
  maxObjects:limit('FORGE_MAX_OBJECTS'),
  maxParts:limit('FORGE_MAX_PARTS')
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
