'use strict';

const byId = id => document.getElementById(id);
const count = n => n.toLocaleString('en-US');
const quotaKeys = ['bytes', 'objects', 'parts'];
const countKeys = ['casObjects', 'actions', 'uniqueChunks', 'casParts'];
const chargeKeys = ['indexedChunkBytes', 'committedEndBytes', 'gapBytes', 'tailBytes', 'actionResultBytes'];
const files = [['segment', 'Segment'], ['index', 'Index']];
const filter = byId('filter');
const rows = byId('rows');
const previous = byId('prev');
const next = byId('next');
const refresh = byId('refresh');
let current;
// Cursors are single-use. Keep at most 16 pages (512 rows) for local navigation.
const pages = [];
let position = 0;
let firstPage = 1;
let expired = false;
let loading = false;
let notice;

function bytes(n) {
  n = Number(n);
  const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB', 'PiB'];
  let i = 0;
  while (n >= 1024 && i < units.length - 1) {
    n /= 1024;
    i++;
  }
  return n.toLocaleString('en-US', { maximumFractionDigits: 2 }) + ' ' + units[i];
}

function size(element, n) {
  element.textContent = bytes(n);
  element.title = count(n) + ' bytes';
}

async function copy(code) {
  const feedback = byId('feedback');
  try {
    await navigator.clipboard.writeText(code.textContent);
    feedback.textContent = 'SHA-256 copied';
  } catch {
    const selection = window.getSelection();
    selection.selectAllChildren(code);
    feedback.textContent = 'Digest selected. Use your device’s copy command.';
  }
  clearTimeout(notice);
  notice = setTimeout(() => { feedback.textContent = ''; }, 3000);
}

function row(item) {
  const entry = byId('entry').content.firstElementChild.cloneNode(true);
  const tag = entry.querySelector('.tag');
  const code = entry.querySelector('code');
  const action = item.kind === 'action';
  tag.textContent = action ? 'Action' : 'CAS';
  tag.classList.toggle('action', action);
  code.textContent = item.hash;
  entry.querySelector('button').addEventListener('click', () => copy(code));
  if (action) entry.querySelector('small').textContent =
    'Input digest size · ' + count(BigInt(item.actionSizeBytes)) + ' bytes';
  size(entry.cells[2], item.sizeBytes);
  entry.cells[3].textContent = action ? '—' : count(item.parts);
  return entry;
}

function renderRows() {
  const query = filter.value.trim().toLowerCase();
  const items = current.items.filter(item => item.hash.includes(query));
  rows.replaceChildren(...items.map(row));
  byId('empty').hidden = items.length > 0;
  byId('empty').textContent = query ? 'No matching digests on this page.' : 'No artifacts in this snapshot.';
  byId('page').textContent = 'Page ' + count(firstPage + position) + ' · ' +
    (query ? count(items.length) + ' of ' : '') + count(current.items.length) + ' on this page';
}

function validate(data) {
  const integer = n => Number.isSafeInteger(n) && n >= 0;
  if (typeof data.snapshot !== 'string' || !data.snapshot ||
      !(data.nextCursor === null || (typeof data.nextCursor === 'string' && data.nextCursor)) ||
      !Array.isArray(data.items) || data.items.length > 32 || !data.items.every(item =>
        typeof item.hash === 'string' && /^[0-9a-f]{64}$/.test(item.hash) && integer(item.sizeBytes) &&
        ((item.kind === 'cas' && integer(item.parts)) ||
         (item.kind === 'action' && typeof item.actionSizeBytes === 'string' &&
          /^\d{1,20}$/.test(item.actionSizeBytes))))) {
    throw new Error('Invalid inventory response.');
  }
  const {admission, counts, charges, observedFileLengths, observedStorage} = data.capacity;
  const decimal = n => typeof n === 'string' && /^(0|[1-9]\d{0,19})$/.test(n);
  const observed = n => n === null || decimal(n);
  if (typeof admission.segmentWritable !== 'boolean' ||
      !quotaKeys.every(key => ['limit', 'used', 'remaining'].every(field => decimal(admission[key][field]))) ||
      !countKeys.every(key => decimal(counts[key])) ||
      !chargeKeys.every(key => decimal(charges[key])) ||
      !observed(observedStorage.totalAllocatedBytes) ||
      !files.every(([file]) => observed(observedFileLengths[file + 'Bytes']) &&
        observed(observedStorage[file].allocatedBytes) &&
        observed(observedStorage[file].filesystemAvailableBytes))) {
    throw new Error('Invalid capacity response.');
  }
}

function renderObservation(id, value) {
  const element = byId(id);
  if (value === null) {
    element.textContent = 'Unavailable';
    element.removeAttribute('title');
  } else size(element, BigInt(value));
}

function renderCapacity({admission, counts, charges, observedFileLengths, observedStorage}) {
  for (const key of quotaKeys) {
    const card = byId('quota-' + key);
    const {used, limit, remaining} = admission[key];
    const meter = card.querySelector('meter');
    // A disabled (zero-limit) quota has no meaningful fraction.
    meter.hidden = limit === '0';
    meter.value = limit === '0' ? 0 : Number(used) / Number(limit);
    for (const [field, value] of Object.entries({used, limit, remaining})) {
      const element = card.querySelector('.' + field);
      if (key === 'bytes') size(element, BigInt(value));
      else element.textContent = count(BigInt(value));
    }
  }
  for (const key of countKeys) byId(key).textContent = count(BigInt(counts[key]));
  for (const key of chargeKeys) size(byId(key), BigInt(charges[key]));
  for (const [file, label] of files) {
    const {allocatedBytes, filesystemAvailableBytes} = observedStorage[file];
    renderObservation('observed' + label + 'Bytes', observedFileLengths[file + 'Bytes']);
    renderObservation('allocated' + label + 'Bytes', allocatedBytes);
    renderObservation('available' + label + 'Bytes', filesystemAvailableBytes);
  }
  renderObservation('totalAllocatedBytes', observedStorage.totalAllocatedBytes);
  byId('segment-recovery').hidden = admission.segmentWritable;
  byId('capacity').hidden = false;
}

function showPage(index) {
  position = index;
  current = pages[index];
  filter.value = '';
  renderRows();
}

function controls() {
  refresh.disabled = false;
  filter.disabled = !current;
  previous.disabled = position === 0;
  next.disabled = position + 1 >= pages.length && (expired || !current?.nextCursor);
}

async function load(fresh) {
  if (loading) return;
  loading = true;
  refresh.disabled = previous.disabled = next.disabled = filter.disabled = true;
  const state = byId('state');
  const problem = byId('problem');
  state.removeAttribute('data-ready');
  state.textContent = 'Loading snapshot…';
  problem.hidden = true;
  problem.textContent = '';
  const cursor = fresh ? null : current.nextCursor;
  try {
    const url = cursor === null ? '/api/inventory' : '/api/inventory?cursor=' + encodeURIComponent(cursor);
    const response = await fetch(url, {
      cache: 'no-store', mode: 'same-origin', redirect: 'error', signal: AbortSignal.timeout(15000)
    });
    if (response.status === 410) {
      expired = true;
      throw new Error();
    }
    if (!response.ok) {
      problem.textContent = response.status === 503 ? 'Inventory is busy. Try again shortly.' :
        response.status === 500 ? 'Inventory failed. Check the store before restarting the server.' :
        'Inventory unavailable (HTTP ' + response.status + ').';
      throw new Error();
    }
    const data = await response.json();
    validate(data);
    if (!fresh && (data.snapshot !== current.snapshot ||
        JSON.stringify(data.capacity) !== JSON.stringify(current.capacity))) {
      expired = true;
      throw new Error();
    }
    if (fresh) {
      pages.length = 0;
      firstPage = 1;
    }
    pages.push(data);
    if (pages.length > 16) {
      pages.shift();
      firstPage++;
    }
    expired = false;
    showPage(pages.length - 1);
    byId('snapshot').textContent = current.snapshot;
    byId('revision').hidden = false;
    renderCapacity(current.capacity);
    state.textContent = 'Snapshot loaded';
    state.setAttribute('data-ready', '');
  } catch {
    state.textContent = current ? 'Showing previous snapshot' : 'Snapshot unavailable';
    if (expired) problem.textContent = 'Snapshot expired. Refresh to start again at the first page.';
    if (!problem.textContent) problem.textContent = 'Could not load inventory. Try refreshing the snapshot.';
    problem.hidden = false;
    if (!current) byId('empty').textContent = 'No snapshot loaded.';
  } finally {
    loading = false;
    controls();
  }
}

function navigate(delta) {
  if (loading) return;
  if (position + delta === pages.length) return load(false);
  showPage(position + delta);
  controls();
}

filter.addEventListener('input', renderRows);
refresh.addEventListener('click', () => load(true));
previous.addEventListener('click', () => navigate(-1));
next.addEventListener('click', () => navigate(1));
load(true);
