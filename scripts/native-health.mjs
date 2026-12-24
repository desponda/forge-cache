import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { performance } from 'node:perf_hooks';
import { createInterface } from 'node:readline';
import { promisify } from 'node:util';

assert.equal(process.argv.length, 3, 'Expected path to forge-service');
const binary = resolve(process.argv[2]);
const root = mkdtempSync(join(tmpdir(), 'forge-health-'));
const actions = join(root, 'actions');
const env = { PATH: process.env.PATH };
const cleanup = new Set();

async function start(args, extraEnv = {}) {
  const child = spawn(binary, args, { env: { ...env, ...extraEnv }, stdio: ['ignore', 'pipe', 'inherit'] });
  const exited = once(child, 'exit');
  const stop = async () => {
    if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
    await exited;
    cleanup.delete(stop);
  };
  cleanup.add(stop);
  const lines = createInterface({ input: child.stdout });
  try {
    const [address] = await Promise.race([
      once(lines, 'line', { signal: AbortSignal.timeout(10000) }),
      exited.then(result => { throw Error(`forge-service exited before binding (${result})`); })
    ]);
    assert.match(address, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
    return { port: Number(address.split(':')[1]), child, stop };
  } finally {
    lines.close();
    child.stdout.resume();
  }
}

async function stalled(port) {
  const sockets = new Set();
  let accepted = 0;
  const server = createServer(socket => {
    ++accepted;
    sockets.add(socket);
    socket.on('error', () => {});
    socket.once('close', () => sockets.delete(socket));
  });
  server.listen(port, '127.0.0.1');
  await once(server, 'listening');
  const stop = async () => {
    for (const socket of sockets) socket.destroy();
    await new Promise(resolve => server.close(resolve));
    cleanup.delete(stop);
  };
  cleanup.add(stop);
  return { accepted: () => accepted, stop };
}

async function command(name, code) {
  try {
    const { stdout, stderr } = await promisify(execFile)(binary, [name, actions], {
      env, timeout: 8000, killSignal: 'SIGKILL', maxBuffer: 32768
    });
    assert.equal(code, 0, `${name} unexpectedly passed`);
    assert.equal(stderr, '');
    return stdout;
  } catch (error) {
    assert.equal(error.code, code, error.stderr || error.message);
    assert.equal(error.signal, null);
    assert.ok(error.stderr.length > 0);
    return error.stdout;
  }
}

const directories = Array.from({ length: 6 }, (_, i) => join(root, `owner${i}`));
const owners = [];
const ports = [];
const metadata = () => ({
  files: readdirSync(actions).sort(),
  placement: readFileSync(join(actions, 'placement.v1')),
  membership: readFileSync(join(actions, 'members.v1'))
});
const owner = (i, port = ports[i] ?? 0, ownerEnv) => start([directories[i], port], ownerEnv);

async function check(first, second = ['ok', 'ok', 'ok']) {
  const expected = [first, second];
  const statuses = ['lost', 'two_unavailable', 'one_unavailable', 'full'];
  const code = expected.flat().every(status => status === 'ok') ? 0 : 1;
  const report = JSON.parse(await command('cluster-health', code));
  assert.equal(report.generation, 1);
  assert.equal(report.groups.length, 2);
  for (const [i, group] of report.groups.entries()) {
    const expectedPorts = ports.slice(i * 3, (i + 1) * 3);
    const responding = expected[i].filter(status => status === 'ok').length;
    assert.deepEqual(group.ports, expectedPorts);
    assert.deepEqual(group.owners.map(o => o.port), expectedPorts);
    assert.deepEqual(group.owners.map(o => o.status), expected[i]);
    assert.equal(group.group, i);
    assert.equal(group.weight, 1);
    assert.equal(group.buckets, 32768);
    assert.equal(group.responding_members, responding);
    assert.equal(group.status, statuses[responding]);
    for (const { status, elapsed_ms } of group.owners) {
      assert.ok(Number.isInteger(elapsed_ms) && elapsed_ms >= 0 && elapsed_ms < 3000);
      if (status === 'timeout') assert.ok(elapsed_ms >= 1750);
    }
  }
}

try {
  for (let i = 0; i < 6; ++i) {
    mkdirSync(directories[i], { mode: 0o700 });
    owners[i] = await owner(i);
    ports[i] = owners[i].port;
  }
  mkdirSync(actions, { mode: 0o700 });
  const router = await start(['cluster', actions, 0, ports.slice(0, 3).join(','), ports.slice(3).join(',')]);
  const original = metadata();
  const full = ['ok', 'ok', 'ok'];
  await check(full);

  await owners[0].stop();
  await check(['transport_error', 'ok', 'ok']);
  await owners[1].stop();
  await check(['transport_error', 'transport_error', 'ok']);
  await owners[2].stop();
  await check(['transport_error', 'transport_error', 'transport_error']);
  owners[2] = await owner(2);

  owners[0] = await owner(0, ports[1]);
  owners[1] = await owner(1, ports[0]);
  await check(['identity_mismatch', 'identity_mismatch', 'ok']);
  await owners[0].stop();
  await owners[1].stop();
  owners[0] = await owner(0, ports[0], { FORGE_RETENTION: 'fifo' });
  await check(['wrong_role', 'transport_error', 'ok']);
  await owners[0].stop();
  owners[1] = await owner(1);

  await owners[3].stop();
  const slow = [await stalled(ports[0]), await stalled(ports[3])];
  const started = performance.now();
  await check(['timeout', 'ok', 'ok'], ['timeout', 'ok', 'ok']);
  assert.ok(performance.now() - started < 3500, 'owner deadlines compounded');
  assert.deepEqual(slow.map(listener => listener.accepted()), [1, 1]);
  for (const listener of slow) await listener.stop();
  owners[0] = await owner(0);
  owners[3] = await owner(3);
  await check(full);
  assert.equal(router.child.exitCode, null);
  assert.equal(router.child.signalCode, null);
  assert.deepEqual(metadata(), original);

  await router.stop();
  await Promise.all(owners.map(instance => instance.stop()));
  const inspected = await command('inspect-cluster', 0);
  assert.equal(inspected, `generation=1\ngroup=0 ports=${ports.slice(0, 3)} weight=1 buckets=32768\n`
    + `group=1 ports=${ports.slice(3)} weight=1 buckets=32768\n`);
  const damaged = Buffer.from(original.membership);
  damaged[damaged.length - 1] ^= 1;
  writeFileSync(join(actions, 'members.v1'), damaged);
  assert.equal(await command('cluster-health', 1), '');
  assert.deepEqual(readFileSync(join(actions, 'members.v1')), damaged);
  console.log('cluster-health fixture passed');
} finally {
  await Promise.allSettled([...cleanup].map(stop => stop()));
  rmSync(root, { recursive: true, force: true });
}
