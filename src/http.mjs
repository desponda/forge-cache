import { digest } from './store.mjs';
import { availableAction } from './actions.mjs';
import * as http from 'node:http';
import { readFileSync } from 'node:fs';

const emptyHash=digest(Buffer.alloc(0));
const peers = new Set(['127.0.0.1', '::1', '::ffff:127.0.0.1']);
const localHost = /^(?:localhost|127\.0\.0\.1|\[::1\])(?::\d+)?$/i;
const route = /^\/(cas|ac)\/([a-f0-9]{64})$/;

export function createServer(store, { maxUpload = 128 * 1024 ** 2, budget = 2 * maxUpload } = {}) {
  let reserved = 0;
  return http.createServer({ requestTimeout: 60_000 }, async (req, res) => {
    const { url, method, headers } = req;
    const send = (status, body = '', type = 'text/plain') => {
      if (!req.complete && status >= 400) res.setHeader('Connection', 'close');
      res.writeHead(status, {
        'Content-Type': type,
        'Content-Length': Buffer.byteLength(body),
        'Cache-Control': 'no-store',
        'X-Content-Type-Options': 'nosniff',
      });
      res.end(method === 'HEAD' ? undefined : body);
    };

    if (!peers.has(req.socket.remoteAddress) || !localHost.test(headers.host)) return send(403);
    try {
      const read = method === 'GET' || method === 'HEAD';
      if (read && url === '/') {
        return send(200, readFileSync(new URL('./index.html', import.meta.url)), 'text/html; charset=utf-8');
      }
      if (read && url === '/api/inventory') {
        return send(200, JSON.stringify(store.inventory()), 'application/json');
      }

      const match = route.exec(url);
      if (!match) return send(404);
      const [, kind, key] = match;
      if (read) {
        if (kind==='cas' && key===emptyHash) return send(200,Buffer.alloc(0),'application/octet-stream');
        const data = store.get(kind,key,kind==='ac' ? {
          validate:bytes=>availableAction(store,bytes)
        } : undefined);
        return data == null ? send(404) : send(200, data, 'application/octet-stream');
      }
      if (method !== 'PUT') {
        res.setHeader('Allow', 'GET, HEAD, PUT');
        return send(405);
      }

      // Reserve before reading. Chunked uploads can consume the entire per-object ceiling.
      const length = Number(headers['content-length'] ?? maxUpload);
      if (length > maxUpload) return send(413);
      if (reserved + length > budget) return send(503);
      reserved += length;
      try {
        const data = Buffer.allocUnsafe(length);
        let used = 0;
        for await (const part of req.iterator({ destroyOnReturn: false })) {
          if (used + part.length > length) return send(413);
          used += part.copy(data, used);
        }
        if (!req.complete) return send(400);
        store.put(kind, key, data.subarray(0, used));
        return send(200);
      } finally {
        reserved -= length;
      }
    } catch (err) {
      if (req.destroyed && !req.complete) return;
      if (err.code === 'QUOTA') return send(507, err.message);
      if (err.code === 'DIGEST') return send(400, 'Digest mismatch');
      console.error('Cache request failed', err);
      if (res.headersSent) res.destroy();
      else send(500);
    }
  });
}
