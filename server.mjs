import { Store } from './store.mjs';
import { createServer } from './http.mjs';

const db = new Store(process.argv[2] ?? 'forge.db');
const server = createServer(db);
server.listen(Number(process.argv[3] ?? 8080),'127.0.0.1',()=>{
  console.log('Forge listening on http://127.0.0.1:'+server.address().port);
});
for (const signal of ['SIGINT','SIGTERM']) process.once(signal,()=>{
  server.close(()=>db.close());
});
