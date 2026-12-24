import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdirSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';

const defs = loader.loadSync('build/bazel/remote/execution/v2/remote_execution.proto', {
  includeDirs: [fileURLToPath(new URL('../../proto/', import.meta.url))], longs: String
});
const { ActionCache, ActionResult, ContentAddressableStorage } =
  grpc.loadPackageDefinition(defs).build.bazel.remote.execution.v2;
const { OK, NOT_FOUND, UNAVAILABLE, DEADLINE_EXCEEDED } = grpc.status;
export const transient = code => code === UNAVAILABLE || code === DEADLINE_EXCEEDED;
export { OK, NOT_FOUND };

async function within(promise, ms, message) {
  let timer;
  try {
    return await Promise.race([promise, new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error(message)), Math.max(1, ms));
    })]);
  } finally {
    clearTimeout(timer);
  }
}

export function startCluster(binary, root, acks, { signal, remaining }) {
  const children = new Map();
  const kill = child => { if (child.pid && !child.exitObserved) child.kill('SIGKILL'); };
  const killAll = () => { for (const child of children.keys()) kill(child); };
  signal.addEventListener('abort', killAll, { once: true });
  process.once('exit', killAll);

  async function start(name, port = '0', peers = []) {
    signal.throwIfAborted();
    const dir = join(root, name);
    mkdirSync(dir, { recursive: true, mode: 0o700 });
    const router = peers.length > 0;
    const args = router ? ['cluster', dir, port, peers.join(',')] : [dir, port];
    const env = {
      PATH: process.env.PATH, FORGE_MAX_BYTES: String(16 << 20),
      FORGE_MAX_OBJECTS: '1024', FORGE_MAX_PARTS: '4096'
    };
    if (router && acks === 2) env.FORGE_MIRROR_ACKS = '2';
    const child = spawn(binary, args, { cwd: dir, env, stdio: ['ignore', 'pipe', 'pipe'] });
    let clients;
    let diagnostics = '';
    let spawnError;
    child.on('error', error => { spawnError = error; });
    child.once('exit', () => { child.exitObserved = true; });
    child.stderr.on('data', data => { diagnostics = (diagnostics + data.toString()).slice(-2048); });
    const closed = new Promise(resolve => child.once('close', (code, reason) => {
      children.delete(child);
      resolve({ code, reason });
    }));
    const closeClients = () => clients?.close();
    signal.addEventListener('abort', closeClients, { once: true });
    async function stop() {
      closeClients();
      kill(child);
      try {
        return await within(closed, 3000, name + ' did not exit after SIGKILL');
      } catch (error) {
        child.stdout.destroy();
        child.stderr.destroy();
        child.unref();
        throw error;
      } finally {
        signal.removeEventListener('abort', closeClients);
      }
    }
    children.set(child, stop);

    try {
      const listening = new Promise((resolve, reject) => {
        let prefix = '';
        let done = false;
        child.stdout.on('data', data => {
          if (done) return;
          const newline = data.indexOf(10);
          const length = newline < 0 ? data.length : newline;
          if (prefix.length + length > 64) {
            done = true;
            reject(new Error(name + ' emitted an oversized listening address'));
            return;
          }
          prefix += data.subarray(0, length).toString('ascii');
          if (newline < 0) return;
          done = true;
          resolve(prefix.trim());
        });
      });
      const address = await within(Promise.race([listening, closed.then(({ code, reason }) => {
        throw spawnError ?? new Error(name + ' exited before listening (' + (reason ?? code) + ')');
      })]), Math.min(10000, remaining()), name + ' did not announce a listening address');
      signal.throwIfAborted();
      assert.match(address, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
      const actualPort = address.split(':')[1];
      if (port !== '0') assert.equal(actualPort, port);
      clients = connect(address, { signal, remaining });
      return {
        ...clients, port: actualPort,
        async crash() {
          const { code, reason } = await stop();
          assert.equal(reason, 'SIGKILL', name + ' exited before injection (' + code + ') ' + diagnostics);
        }
      };
    } catch (error) {
      await stop();
      signal.throwIfAborted();
      throw new Error(name + ' startup failed' + (diagnostics ? '\n' + diagnostics.trim() : ''), { cause: error });
    }
  }

  async function dispose() {
    const results = await Promise.allSettled([...children.values()].map(stop => stop()));
    signal.removeEventListener('abort', killAll);
    if (!children.size) process.removeListener('exit', killAll);
    for (const result of results) {
      if (result.status === 'rejected') throw result.reason;
    }
  }
  return { start, dispose };
}

function connect(address, { signal, remaining }) {
  const options = {
    'grpc.enable_retries': 0, 'grpc.max_receive_message_length': 256 << 10,
    'grpc.max_send_message_length': 256 << 10
  };
  const cas = new ContentAddressableStorage(address, grpc.credentials.createInsecure(), options);
  const ac = new ActionCache(address, grpc.credentials.createInsecure(), options);
  const close = () => { cas.close(); ac.close(); };
  async function call(client, method, body, timeout) {
    signal.throwIfAborted();
    try {
      const reply = await promisify(client[method].bind(client))(
        { digestFunction: 1, ...body }, { deadline: Date.now() + Math.min(8000, timeout ?? Infinity, remaining()) });
      return { code: OK, source: 'rpc', reply };
    } catch (error) {
      signal.throwIfAborted();
      if (!transient(error.code) && error.code !== NOT_FOUND) throw error;
      return { code: error.code, source: 'rpc' };
    }
  }
  async function batch(method, body, items, verify, timeout) {
    const result = await call(cas, method, body, timeout);
    if (result.code !== OK) return items.map(() => result);
    const { responses } = result.reply;
    assert.equal(responses?.length, items.length, method + ' returned the wrong number of items');
    return responses.map((response, i) => {
      assert.deepEqual(response.digest, items[i].digest);
      const code = response.status?.code ?? OK;
      verify(response, items[i], code);
      return { code, source: 'item' };
    });
  }

  return {
    close,
    async write(item) {
      const [result] = await batch('batchUpdateBlobs', { requests: [item] }, [item], () => {});
      return result;
    },
    read(items, timeout) {
      return batch('batchReadBlobs', { digests: items.map(item => item.digest) }, items,
        ({ data, compressor }, item, code) => {
          assert.equal(compressor ?? 0, 0);
          if (code === OK) assert.deepEqual(data, item.data, 'successful read returned the wrong bytes');
          else assert.equal(data?.length ?? 0, 0, 'failed read returned payload bytes');
        }, timeout);
    },
    async action(method, request, expected) {
      const { code, source, reply } = await call(ac, method, request);
      if (code === OK) {
        assert.deepEqual(reply, ActionResult.deserialize(ActionResult.serialize(expected)),
          'successful action RPC returned the wrong result');
      }
      return { code, source };
    }
  };
}
