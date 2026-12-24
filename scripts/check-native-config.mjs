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
    for (const name of source.matchAll(/\bFORGE_[A-Z0-9_]+\b/g)) {
      if (!excluded(file, name[0])) found.add(name[0]);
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
    }
    else if (entry.isFile() && entry.name.endsWith('.rs')) {
      result.push({ file: relative, source: readFileSync(path.join(root, relative), 'utf8') });
    }
  }
  return result;
}

function compare(sourceFiles, doc, entries) {
  const codeNames = discover(sourceFiles);
  const refs = new Set();
  const ids = new Set();
  for (const item of entries) {
    if (ids.has(item.name)) issue(`duplicate reference for ${item.name}`);
    ids.add(item.name);
    if (!item.role || !item.default || !item.restrictions) issue(`incomplete role/default/restrictions for ${item.name}`);
    if (!doc.includes(`\`${item.name}\``)) issue(`missing operator table entry for ${item.name}`);
    refs.add(item.name);
  }
  for (const name of codeNames) if (!refs.has(name)) issue(`native setting ${name} has no operator reference`);
  for (const name of refs) if (!codeNames.has(name)) issue(`stale operator reference ${name}`);
  return codeNames;
}

function selfTest() {
  const before = errors.length;
  const fixtures = [
    { file: 'native/service/src/main.rs', source: 'std::env::var("FORGE_NEW_LIMIT"); std::env::var_os("FORGE_TEST_DISK_FAULT");' },
    { file: 'native/service/examples/bench.rs', source: 'std::env::var("FORGE_BENCH_TRACE");' },
    { file: 'native/service/tests/config.rs', source: 'std::env::var("FORGE_TEST_FIXTURE");' },
  ];
  const found = discover(fixtures);
  assert.deepEqual([...found], ['FORGE_NEW_LIMIT']);
  const beforeNew = errors.length;
  compare(fixtures, '`FORGE_NEW_LIMIT`', []);
  assert.ok(errors.slice(beforeNew).some(error => error.includes('FORGE_NEW_LIMIT has no operator reference')));
  assert.equal(errors.length, before + 1);
}

selfTest();
errors.length = 0;
const codeBlock = /```json native-config-inventory\s*[\s\S]*?\s*```/;
const humanReference = reference.replace(codeBlock, '');
const sourceFiles = rustFiles('native');
const names = compare(sourceFiles, humanReference, inventory.variables);
if (names.size !== inventory.variables.length) issue('inventory has duplicate or missing native settings');

if (errors.length) {
  console.error(errors.join('\n'));
  process.exitCode = 1;
} else {
  console.log(`Checked ${names.size} native FORGE_ settings against ${sourceFiles.length} Rust files.`);
}
