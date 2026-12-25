// Check active runbook CLI examples against the service usage and fixtures.
import assert from 'node:assert/strict';
import { existsSync, readFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const guideFiles = [
  'README.md', 'docs/HEALTH.md', 'docs/OPERATIONS.md', 'docs/RECLAIM.md', 'docs/RECLAIM_BATCH.md',
  'docs/RECONCILE.md', 'docs/SCRUB.md', 'docs/REPAIR_STATUS.md', 'docs/ESTIMATE.md',
  'docs/MAINTENANCE_COMMANDS.md', 'docs/LIVE_GROWTH.md',
];
const read = file => readFileSync(path.join(root, file), 'utf8');
const inventoryDoc = read('docs/MAINTENANCE_COMMANDS.md');
const inventoryText = /```json maintenance-cli-inventory\s*([\s\S]*?)\s*```/.exec(inventoryDoc)?.[1];
if (!inventoryText) throw Error('missing machine-readable CLI inventory');
const inventory = JSON.parse(inventoryText);
const usageSource = read(inventory.usageSource);
const usage = /usage: forge-service ([\s\S]*?)"\.into\(\)/.exec(usageSource)?.[1];
if (!usage) throw Error(`could not read usage text from ${inventory.usageSource}`);

const errors = [];
function issue(file, message) { errors.push(`${file}: ${message}`); }
function checkInventory() {
  const ids = new Set();
  for (const form of inventory.forms) {
    if (ids.has(form.id)) issue(inventory.usageSource, `duplicate inventory id ${form.id}`);
    ids.add(form.id);
    if (!usage.includes(form.usage)) issue(inventory.usageSource, `usage no longer contains ${form.usage}`);
    if (!Number.isInteger(form.minArgs) || form.minArgs < 1 ||
        (form.maxArgs !== null && (!Number.isInteger(form.maxArgs) || form.maxArgs < form.minArgs))) {
      issue('docs/MAINTENANCE_COMMANDS.md', `invalid arity for ${form.id}`);
    }
    for (const evidence of form.evidence) {
      if (!existsSync(path.join(root, evidence.file))) issue(evidence.file, `missing fixture for ${form.id}`);
      else if (!read(evidence.file).includes(evidence.text)) issue(evidence.file, `fixture no longer exercises ${form.id}`);
    }
  }
  if (ids.size < 6) issue('docs/MAINTENANCE_COMMANDS.md', 'inventory must cover at least six CLI operations');
}

function tokenize(line) {
  return [...line.matchAll(/"([^"]*)"|'([^']*)'|([^\s]+)/g)]
    .map(match => match[1] ?? match[2] ?? match[3])
    .filter(token => !['&&', '||', '|', ';', '2>&1'].includes(token));
}

function commandForm(args) {
  if (args[0] === 'maintenance') {
    const found = inventory.forms.find(form => form.prefix[0] === 'maintenance' && form.prefix[1] === args[1]);
    return found ? { form: found } : { error: `stale maintenance subcommand ${args[1] ?? '(missing)'}` };
  }
  if (['reclaim', 'reclaim-batch'].includes(args[0])) {
    const form = inventory.forms.find(item => item.prefix[0] === args[0]);
    if (!form.modes.includes(args[1])) return { error: `stale ${args[0]} mode ${args[1] ?? '(missing)'}` };
    return { form };
  }
  const form = inventory.forms.find(item =>
    item.prefix.length === 1 && [item.prefix[0], ...(item.aliases ?? [])].includes(args[0]));
  if (form) return { form };
  const owner = inventory.forms.find(item => item.default);
  const first = args[0] ?? '';
  if (owner && args.length && (first.startsWith('$') || first.startsWith('.') || first.includes('/'))) return { form: owner };
  return { error: `unknown forge-service command ${args[0] ?? '(missing)'}` };
}

function checkInvocation(args, file) {
  const found = commandForm(args);
  if (found.error) { issue(file, found.error); return null; }
  const { form } = found;
  if (args.length < form.minArgs) issue(file, `missing arguments for ${form.id}: got ${args.length}, need ${form.minArgs}`);
  if (form.maxArgs !== null && args.length > form.maxArgs) issue(file, `extra arguments for ${form.id}: got ${args.length}, max ${form.maxArgs}`);
  return form.id;
}

function checkPathToken(raw, file) {
  const token = raw.replace(/^[({[]+|[)},;]+$/g, '').split('=', 2).at(-1);
  if (!token || token.includes('$') || token.startsWith('<') || token === '...' ||
      token.startsWith('native/service/target/')) return;
  const match = /(?:^|\b)((?:scripts|deploy|native|docs)\/[\w./-]+)$/.exec(token);
  if (match && !existsSync(path.join(root, match[1]))) issue(file, `broken repository path ${match[1]}`);
}

function checkLine(line, file, aliases, documented) {
  const tokens = tokenize(line.replace(/\\\s*$/, ''));
  for (const token of tokens) checkPathToken(token, file);
  // Node fixtures take the binary as data, followed by their own arguments.
  if (tokens[0] === 'node') return;
  for (let i = 0; i < tokens.length; i++) {
    const token = tokens[i];
    const name = token === 'forge-service' || (i === 0 && token.endsWith('/forge-service'))
      ? 'forge-service' : aliases.get(token);
    if (name === 'forge-service') {
      const id = checkInvocation(tokens.slice(i + 1), file);
      if (id) documented.add(id);
      return;
    }
  }
  const first = tokens[0];
  if (first && ['maintenance', 'scrub', 'reconcile', 'reclaim', 'reclaim-batch', 'inspect-cluster', 'cluster-health', 'repair-status',
    'plan-growth', 'estimate-growth',
    'prefill', 'grow-live', 'cluster-current', 'grow', 'finish-growth', 'enroll', 'repair', 'rebuild', 'check'].includes(first)) {
    const id = checkInvocation(tokens, file);
    if (id) documented.add(id);
  }
}

function shellLines(content, file, documented) {
  const aliases = new Map();
  const joined = [];
  for (const raw of content.split(/\r?\n/)) {
    const line = raw.trim();
    if (!line || line.startsWith('#')) continue;
    const assignment = /^([A-Za-z_][\w]*)=(.+)$/.exec(line);
    if (assignment && /(?:^|\/)forge-service(?:$|\s)/.test(assignment[2])) {
      aliases.set(`$${assignment[1]}`, 'forge-service');
      checkPathToken(assignment[2].replace(/^['"]|['"]$/g, ''), file);
      continue;
    }
    const previous = joined.pop();
    if (previous && previous.endsWith('\\')) joined.push(`${previous.slice(0, -1)} ${line}`);
    else { if (previous) joined.push(previous); joined.push(line); }
  }
  for (const line of joined) checkLine(line, file, aliases, documented);
}

function activeCommands(markdown, file, documented) {
  let rest = markdown;
  const fence = /^ {0,3}(`{3,}|~{3,})([^\r\n]*)\r?\n([\s\S]*?)^ {0,3}\1[^\r\n]*(?:\r?\n|$)/gm;
  rest = rest.replace(fence, (whole, _mark, info, body) => {
    if (/^(?:sh|bash|shell)\b/i.test(info.trim())) shellLines(body, file, documented);
    return '\n';
  });
  const lines = rest.split(/\r?\n/);
  const indented = [];
  let block = [];
  for (const line of lines) {
    const match = /^(?: {4}|\t)(.*)$/.exec(line);
    if (match) block.push(match[1]);
    else if (block.length) { indented.push(block.join('\n')); block = []; }
  }
  if (block.length) indented.push(block.join('\n'));
  for (const part of indented) shellLines(part, file, documented);
  rest = rest.replace(/^(?: {4}|\t).*$/gm, '');
  for (const [, code] of rest.matchAll(/`([^`\n]+)`/g)) {
    const tokens = tokenize(code.trim());
    const bare = tokens[0] === 'forge-service' ? tokens.length > 1
      : tokens[0] === 'maintenance' ? tokens.length > 2 : tokens.length > 1;
    if (bare && /^(?:forge-service|(?:maintenance|scrub|reconcile|reclaim-batch|reclaim|inspect-cluster|cluster-health|repair-status|plan-growth|estimate-growth|prefill|grow-live|cluster-current|grow|finish-growth|enroll|repair|rebuild|check)\b)/.test(code.trim())) {
      checkLine(code.trim(), file, new Map(), documented);
    }
  }
}

function checkAll() {
  checkInventory();
  const documented = new Set();
  for (const file of guideFiles) activeCommands(read(file), file, documented);
  if (documented.size < 6) issue('docs/MAINTENANCE_COMMANDS.md', `only ${documented.size} CLI forms found in active guides`);
  return { documented, errors };
}

function selfTest() {
  const before = errors.length;
  assert.match(commandForm(['maintenance', 'wrong']).error, /stale maintenance/);
  assert.match(commandForm(['reclaim', 'delete']).error, /stale reclaim/);
  const short = checkInvocation(['reconcile', 'ACTION_DIR', '2', '0', '32'], 'self-test');
  assert.equal(short, 'reconcile');
  assert.match(errors.at(-1), /missing arguments/);
  const shortReclaim = checkInvocation(['reclaim', 'preview', 'ACTION_DIR', '2', '9101', '8', 'start', 'OWNER1'], 'self-test');
  assert.equal(shortReclaim, 'reclaim');
  assert.match(errors.at(-1), /missing arguments/);
  checkPathToken('scripts/not-present.mjs', 'self-test');
  assert.match(errors.at(-1), /broken repository path/);
  checkPathToken('"$ACTION_DIR"', 'self-test');
  checkPathToken('native/service/target/release/forge-service', 'self-test');
  assert.equal(errors.length, before + 3);
  assert.ok(!guideFiles.includes('docs/VERIFICATION.md'), 'historical experiment transcript must stay excluded');
}

selfTest();
errors.length = 0;
const result = checkAll();
if (result.errors.length) {
  console.error(result.errors.join('\n'));
  process.exitCode = 1;
} else {
  console.log(`Checked ${result.documented.size} active CLI forms in ${guideFiles.length} operator guides; inventory and paths are valid.`);
}
