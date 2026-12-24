import { readFileSync } from 'node:fs';

const counters = ['wchar', 'syscw', 'write_bytes', 'cancelled_write_bytes'];

export function parseIo(text = '') {
  const io = Object.fromEntries(counters.map(key => [key, null]));
  for (const line of text.split('\n')) {
    const match = /^(\w+):\s*(\d+)\s*$/.exec(line);
    if (!match || !Object.hasOwn(io, match[1])) continue;
    const value = Number(match[2]);
    if (Number.isSafeInteger(value)) io[match[1]] = value;
  }
  return io;
}

// Whole process, including the measurement code. No device attribution.
export function sample() {
  let text;
  if (process.platform === 'linux') {
    try { text = readFileSync('/proc/self/io', 'utf8'); }
    catch { /* procfs may be unavailable or restricted. */ }
  }
  const io = parseIo(text);
  const rss = process.memoryUsage.rss();
  const { user, system } = process.cpuUsage();
  return { userUs:user, systemUs:system, rssBytes:rss, io };
}

export function delta(before, after) {
  const io = {};
  for (const key of counters) {
    const a = before.io[key], b = after.io[key];
    io[key] = Number.isSafeInteger(a) && Number.isSafeInteger(b) && b >= a ? b-a : null;
  }
  return {
    userUs:after.userUs-before.userUs, systemUs:after.systemUs-before.systemUs,
    rssBeforeBytes:before.rssBytes, rssAfterBytes:after.rssBytes, io
  };
}
