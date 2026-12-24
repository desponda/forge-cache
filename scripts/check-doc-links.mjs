#!/usr/bin/env node
import { readFile, readdir, stat } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');

async function markdownFiles(dir) {
  const entries = await readdir(dir, { withFileTypes: true });
  const files = [];
  for (const entry of entries) {
    const file = path.join(dir, entry.name);
    if (entry.isDirectory()) files.push(...await markdownFiles(file));
    else if (entry.isFile() && entry.name.endsWith('.md')) files.push(file);
  }
  return files;
}

function slug(text) {
  return text.toLowerCase().trim().replace(/<[^>]*>/g, '')
    .replace(/[`*_~]/g, '').replace(/[^\p{L}\p{N}\s-]/gu, '')
    .replace(/\s+/g, '-').replace(/-+/g, '-');
}

function inspect(source) {
  const headings = new Set();
  const counts = new Map();
  const lines = source.split(/\r?\n/);
  let fence = null;
  for (let i = 0; i < lines.length; i++) {
    const marker = lines[i].match(/^\s{0,3}(```+|~~~+)/)?.[1];
    if (marker) { if (!fence) fence = marker[0]; else if (marker[0] === fence) fence = null; continue; }
    if (fence) { lines[i] = ''; continue; }
    const heading = lines[i].match(/^\s{0,3}#{1,6}\s+(.+?)\s*#*\s*$/)?.[1];
    if (heading) {
      const base = slug(heading), count = counts.get(base) ?? 0;
      counts.set(base, count + 1);
      headings.add(count ? `${base}-${count}` : base);
    }
    lines[i] = lines[i].replace(/(`+)[^`]*?\1/g, '');
  }
  return { text: lines.join('\n'), headings };
}

const files = [path.join(root, 'README.md'), ...await markdownFiles(path.join(root, 'docs'))];
const cache = new Map();
const errors = [];
for (const file of files) {
  const relative = path.relative(root, file);
  const { text, headings } = inspect(await readFile(file, 'utf8'));
  cache.set(file, headings);
  for (const match of text.matchAll(/!?\[[^\]]*\]\(\s*(?:<([^>]+)>|([^\s)]+))(?:\s+[^)]*)?\)/g)) {
    const target = match[1] ?? match[2];
    if (/^(?:[a-z][a-z\d+.-]*:|\/\/)/i.test(target)) continue;
    const [pathname, rawFragment] = target.split('#', 2);
    let destination;
    try { destination = pathname ? path.resolve(path.dirname(file), decodeURIComponent(pathname)) : file; }
    catch { errors.push(`${relative}: invalid link encoding: ${target}`); continue; }
    if (!destination.startsWith(`${root}${path.sep}`) && destination !== root) {
      errors.push(`${relative}: link escapes repository: ${target}`); continue;
    }
    try {
      const info = await stat(destination);
      if (rawFragment && info.isFile() && destination.endsWith('.md')) {
        if (!cache.has(destination)) cache.set(destination, inspect(await readFile(destination, 'utf8')).headings);
        if (!cache.get(destination).has(decodeURIComponent(rawFragment).toLowerCase()))
          errors.push(`${relative}: missing heading #${rawFragment} in ${path.relative(root, destination)}`);
      }
    } catch { errors.push(`${relative}: missing local target: ${target}`); }
  }
}

if (errors.length) { console.error(errors.join('\n')); process.exitCode = 1; }
else console.log(`Checked ${files.length} Markdown files; local links and heading anchors are valid.`);
