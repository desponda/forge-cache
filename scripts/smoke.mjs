import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { Store } from '../src/store.mjs';
import { createServer } from '../src/http.mjs';
import { fileURLToPath } from 'node:url';

const store = new Store(':memory:');
const server = createServer(store).listen(0,'127.0.0.1');
await once(server,'listening');
try {
  const script = fileURLToPath(new URL('./bazel-smoke.ps1',import.meta.url));
  const proc = spawn('pwsh',['-NoProfile','-File',script,'-Url',
    'http://127.0.0.1:'+server.address().port, ...process.argv.slice(2)],{stdio:'inherit'});
  const [code] = await once(proc,'exit');
  if (code !== 0 || !store.inventory().objects.some(o=>o.kind==='ac'))
    throw Error('Bazel integration failed');
} finally {
  server.close();
  store.close();
}
