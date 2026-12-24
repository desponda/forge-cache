// Keep the operator reference aligned with native Rust environment settings.
import assert from 'node:assert/strict';
import { readdirSync, readFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const referencePath = 'docs/NATIVE_CONFIG.md';
const reference = readFileSync(path.join(root, referencePath), 'utf8');
const block = /```json native-config-inventory\s*([\s\S]*?)\s*```/.exec(reference)?.[1];
if (!block) throw Error(`missing native configuration inventory in ${referencePath}`);
const inventory = JSON.parse(block);
const errors = [];
const issue = message => errors.push(message);

function excluded(file, name) {
  return /(?:^|\/)(?:examples|benches|benchmark|benchmarks|test|tests|target)(?:\/|$)/.test(file) ||
    name.startsWith('FORGE_TEST_') || name.startsWith('FORGE_BENCH_');
}

function discover(files) {
  const found = new Set();
  for (const { file, source } of files) {
    for (const match of source.matchAll(/\bFORGE_[A-Z0-9_]+\b/g)) {
      if (!excluded(file, match[0])) found.add(match[0]);
    }
  }
  return found;
}

function rustFiles(directory) {
  const result = [];
  for (const entry of readdirSync(path.join(root, directory), { withFileTypes: true })) {
    const relative = path.posix.join(directory, entry.name);
    if (entry.isDirectory() && !/(?:^|\/)(?:examples|benches|benchmark|benchmarks|test|tests|target)(?:\/|$)/.test(relative)) {
      result.push(...rustFiles(relative));
    } else if (entry.isFile() && entry.name.endsWith('.rs')) {
      result.push({ file: relative, source: readFileSync(path.join(root, relative), 'utf8') });
    }
  }
  return result;
}

function compare(sourceFiles, doc, entries, usage, commands = inventory.usageCommands) {
  const codeNames = discover(sourceFiles);
  const refs = new Set();
  const ids = new Set();
  for (const item of entries) {
    if (ids.has(item.name)) issue(`duplicate reference for ${item.name}`);
    ids.add(item.name);
    if (!item.role || !item.default || !item.accepted || !item.restrictions || !item.source) {
      issue(`incomplete role/default/accepted/restrictions/source for ${item.name}`);
    }
    if (!doc.includes(`\`${item.name}\``)) issue(`missing operator table entry for ${item.name}`);
    const source = sourceFiles.find(file => file.file === item.source)?.source;
    if (!source?.includes(item.name)) issue(`configured source ${item.source} does not read ${item.name}`);
    for (const rejection of item.rejections ?? []) {
      const rejectingSource = sourceFiles.find(file => file.file === rejection.file)?.source;
      if (!rejectingSource?.includes(rejection.setting ?? item.name) || !rejectingSource?.includes(rejection.text)) {
        issue(`role rejection for ${item.name} drifted in ${rejection.file}: ${rejection.text}`);
      }
    }
    refs.add(item.name);
  }
  for (const name of codeNames) if (!refs.has(name)) issue(`native setting ${name} has no operator reference`);
  for (const name of refs) if (!codeNames.has(name)) issue(`stale operator reference ${name}`);
  for (const command of commands) {
    if (!usage.includes(command)) issue(`usage text is missing ${command}`);
  }
  return codeNames;
}

function selfTest() {
  const synthetic = [{ file: 'native/service/src/main.rs', source: 'std::env::var("FORGE_NEW_LIMIT");' }];
  const before = errors.length;
  const found = discover([
    ...synthetic,
    { file: 'native/service/examples/bench.rs', source: 'FORGE_BENCH_TRACE' },
    { file: 'native/service/tests/config.rs', source: 'FORGE_TEST_FIXTURE' },
  ]);
  assert.deepEqual([...found], ['FORGE_NEW_LIMIT']);
  compare(synthetic, '`FORGE_NEW_LIMIT`', [], 'usage: forge-service', []);
  assert.ok(errors.some(error => error.includes('FORGE_NEW_LIMIT has no operator reference')));
  errors.length = before;

  const source = { file: 'native/service/src/frontend.rs', source: 'FORGE_MIN_FREE_BYTES applies only to storage' };
  const entry = {
    name: 'FORGE_MIN_FREE_BYTES', role: 'owner', default: '0', accepted: 'unsigned',
    restrictions: 'owner only', source: source.file,
    rejections: [{ file: source.file, text: 'applies only to storage' }],
  };
  const beforeRole = errors.length;
  compare([source], '`FORGE_MIN_FREE_BYTES`', [entry], 'usage: forge-service repair-status', ['repair-status']);
  assert.equal(errors.length, beforeRole);
  compare([{ ...source, source: source.source.replace('applies only to storage', 'is unsupported') }],
    '`FORGE_MIN_FREE_BYTES`', [entry], 'usage: forge-service repair-status', ['repair-status']);
  assert.ok(errors.some(error => error.includes('role rejection for FORGE_MIN_FREE_BYTES')));
  const beforeUsage = errors.length;
  compare([source], '`FORGE_MIN_FREE_BYTES`', [entry], 'usage: forge-service check', ['repair-status']);
  assert.ok(errors.slice(beforeUsage).some(error => error.includes('usage text is missing repair-status')));
  errors.length = before;
}

selfTest();
errors.length = 0;
const codeBlock = /```json native-config-inventory\s*[\s\S]*?\s*```/;
const humanReference = reference.replace(codeBlock, '');
const sourceFiles = rustFiles('native');
const main = sourceFiles.find(file => file.file === 'native/service/src/main.rs')?.source ?? '';
const usage = /usage: forge-service ([^\"]+)/.exec(main)?.[0] ?? '';
const names = compare(sourceFiles, humanReference, inventory.variables, usage);
if (names.size !== inventory.variables.length) issue('inventory has duplicate or missing native settings');

if (errors.length) {
  console.error(errors.join('\n'));
  process.exitCode = 1;
} else {
  console.log(`Checked ${names.size} native FORGE_ settings, role errors and ${inventory.usageCommands.length} usage commands against ${sourceFiles.length} Rust files.`);
}
