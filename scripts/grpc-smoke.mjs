import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { fileURLToPath } from 'node:url';
import { Store } from '../src/store.mjs';
import { startGrpc } from '../src/grpc.mjs';

const store = new Store(':memory:');
const { server, port } = await startGrpc(store, 0);
try {
  const script = fileURLToPath(new URL('./bazel-smoke.ps1', import.meta.url));
  const proc = spawn('pwsh', ['-NoProfile', '-File', script, '-Url',
    'grpc://127.0.0.1:' + port, ...process.argv.slice(2)], { stdio: 'inherit' });
  const [code] = await once(proc, 'exit');
  if (code !== 0) throw Error('Bazel gRPC integration failed');
  const kinds = new Set(store.inventory().objects.map(o => o.kind));
  for (const kind of ['cas', 'ac']) {
    if (!kinds.has(kind)) throw Error('Missing gRPC cache entries for ' + kind);
  }
} finally {
  server.forceShutdown();
  store.close();
}
