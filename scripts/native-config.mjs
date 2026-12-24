#!/usr/bin/env node
// Small binary-driven configuration checks. All paths and listeners are local.
import assert from 'node:assert/strict';
import { mkdtempSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const binary = process.argv[2];
if (!binary) throw Error('usage: node scripts/native-config.mjs PATH_TO_FORGE_SERVICE');
const executable = path.resolve(binary);
const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const scratch = mkdtempSync(path.join(tmpdir(), 'forge-native-config-'));

function run(args, env = {}) {
  const result = spawnSync(executable, args, {
    cwd: root,
    encoding: 'utf8',
    timeout: 10_000,
    env: { ...process.env, ...env },
  });
  if (result.error) throw result.error;
  return result;
}

function rejected(args, env, message) {
  const result = run(args, env);
  assert.notEqual(result.status, 0, `expected failure for ${args.join(' ')}`);
  assert.match(result.stderr, new RegExp(message.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')));
  return result;
}

try {
  const help = run([]);
  assert.notEqual(help.status, 0, 'missing arguments should print usage and fail');
  for (const command of ['repair-status', 'estimate-growth', 'reconcile', 'reclaim-batch']) {
    assert.ok(help.stderr.includes(command), `usage text is missing ${command}`);
  }

  const ownerDir = path.join(scratch, 'invalid-owner');
  rejected([ownerDir, '0'], { FORGE_MIN_FREE_BYTES: 'not-a-number' },
    'FORGE_MIN_FREE_BYTES must be an unsigned byte count');
  assert.deepEqual(directoryEntries(ownerDir), [], 'invalid owner config must fail before creating store files');

  const frontend = rejected(['frontend', '1', '0'], { FORGE_MIN_FREE_BYTES: '1' },
    'FORGE_MIN_FREE_BYTES applies only to storage');
  assert.ok(!frontend.stdout.includes('metrics='), 'frontend must reject storage config before binding');
  const malformedCoalescing = rejected(['frontend', '1', '0'], {
    FORGE_FRONTEND_RAM_BYTES: '0', FORGE_FRONTEND_RAM_COALESCE: '2'
  }, 'FORGE_FRONTEND_RAM_COALESCE must be 0 or 1');
  assert.equal(malformedCoalescing.stdout, '', 'frontend must validate coalescing before binding');

  rejected(['cluster', path.join(scratch, 'bad-budget'), '0', '1,2,3'],
    { FORGE_CLUSTER_READ_FALLBACK: '2' }, 'FORGE_CLUSTER_READ_FALLBACK must be 0 or 1');
  rejected(['cluster', path.join(scratch, 'bad-parallel'), '0', '1,2,3'],
    { FORGE_CLUSTER_PARALLEL: '2' }, 'FORGE_CLUSTER_PARALLEL must be 0 or 1');
  rejected(['cluster-edge', path.join(scratch, 'absent-edge'), '0', '1'],
    { FORGE_MIRROR_ACKS: '2' }, 'edge requires strict acknowledgements');
  rejected(['cluster', path.join(scratch, 'bad-verify'), '0', '1,2,3'],
    { FORGE_LOCAL_VERIFY: '2' }, 'FORGE_LOCAL_VERIFY must be 0 or 1');
  for (const args of [['frontend', '1', '0'], ['cluster-edge', scratch, '0', '1']]) {
    rejected(args, { FORGE_LOCAL_VERIFY: '1' }, 'local verification requires an owner or cluster authority');
  }
  for (const args of [['cluster', scratch, '0', '1,2,3'], ['cluster-edge', scratch, '0', '1']]) {
    rejected(args, { FORGE_EDGE_REPAIR: '1' }, 'edge repair requires FORGE_MIRROR_ACKS=2');
    rejected(args, { FORGE_EDGE_REPAIR: '2' }, 'FORGE_EDGE_REPAIR must be 0 or 1');
  }
  const routerDir = path.join(scratch, 'invalid-router');
  rejected(['cluster', routerDir, '0', '1,2,3'], { FORGE_MIN_FREE_BYTES: '1' },
    'FORGE_MIN_FREE_BYTES is unsupported on cluster routers');
  assert.deepEqual(directoryEntries(routerDir), [], 'router role rejection must precede cluster state creation');
  console.log('Checked usage, malformed owner config and frontend/router role rejection.');
} finally {
  rmSync(scratch, { recursive: true, force: true });
}

function directoryEntries(directory) {
  try {
    return readdirSync(directory);
  } catch (error) {
    if (error.code === 'ENOENT') return [];
    throw error;
  }
}
