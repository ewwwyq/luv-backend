'use strict';
const express = require('express');
const { Readable } = require('node:stream');

const PORT = process.env.PORT || 3030;
const BASE = String(process.env.UPSTREAM_BASE || '').replace(/\/+$/, '');
const ORIGIN = process.env.CORS_ORIGIN || '*';
const TIMEOUT = +process.env.UPSTREAM_TIMEOUT_MS || 10000;

const app = express();
app.set('trust proxy', true);

app.use((req, res, next) => {
  res.set({
    'Access-Control-Allow-Origin': ORIGIN,
    'Access-Control-Allow-Methods': 'GET,HEAD,OPTIONS',
    'Access-Control-Allow-Headers': 'Content-Type,Range',
    'Access-Control-Expose-Headers': 'Content-Length,Content-Range,Accept-Ranges'
  });
  if (req.method === 'OPTIONS') return res.sendStatus(204);
  next();
});

const fail = (res, code, msg) => res.status(code).json({ error: msg });

app.get('/health', (req, res) => res.json({ ok: true, upstream: !!BASE }));

app.use('/api', (req, res, next) => {
  if (!BASE) return fail(res, 503, 'UPSTREAM_BASE не задан');
  next();
});

// поиск: пересылаем параметры в tapedeck как есть
app.get('/api/search', async (req, res) => {
  try {
    const u = new URL(BASE + '/api/search');
    for (const [k, v] of Object.entries(req.query)) {
      if (typeof v === 'string') u.searchParams.set(k, v);
    }
    const r = await fetch(u, { headers: { Accept: 'application/json' }, signal: AbortSignal.timeout(TIMEOUT) });
    if (!r.ok) return fail(res, 502, 'upstream ' + r.status);
    res.set('Cache-Control', 'public, max-age=60').json(await r.json());
  } catch (e) {
    console.error('search:', e.message);
    fail(res, 502, 'upstream недоступен');
  }
});

// данные о потоке: ссылки на сам tapedeck подменяем на /api/media
app.get('/api/stream', async (req, res) => {
  const id = String(req.query.id || '');
  if (!id) return fail(res, 400, 'id required');
  try {
    const u = new URL(BASE + '/api/stream');
    u.searchParams.set('id', id);
    const r = await fetch(u, { headers: { Accept: 'application/json' }, signal: AbortSignal.timeout(TIMEOUT) });
    if (!r.ok) return fail(res, 502, 'upstream ' + r.status);
    const info = await r.json();
    if (info && typeof info.url === 'string') {
      const abs = new URL(info.url, BASE + '/');
      const pub = (process.env.PUBLIC_URL || `${req.protocol}://${req.get('host')}`).replace(/\/+$/, '');
      info.url = abs.origin === new URL(BASE).origin
        ? pub + '/api/media?u=' + encodeURIComponent(abs.pathname + abs.search)
        : abs.toString();
    }
    res.set('Cache-Control', 'no-store').json(info);
  } catch (e) {
    console.error('stream:', e.message);
    fail(res, 502, 'upstream недоступен');
  }
});

// отдача аудио с поддержкой Range (перемотка)
app.get('/api/media', async (req, res) => {
  let target;
  try { target = new URL(String(req.query.u || ''), BASE + '/'); }
  catch { return fail(res, 400, 'bad url'); }
  if (target.origin !== new URL(BASE).origin) return fail(res, 403, 'forbidden');

  const ac = new AbortController();
  res.on('close', () => ac.abort());
  try {
    const headers = {};
    if (req.headers.range) headers.Range = req.headers.range;
    const r = await fetch(target, { headers, signal: ac.signal });
    res.status(r.status);
    for (const h of ['content-type', 'content-length', 'content-range', 'accept-ranges', 'etag', 'last-modified']) {
      const v = r.headers.get(h);
      if (v) res.set(h, v);
    }
    if (r.headers.get('content-encoding')) res.removeHeader('content-length');
    if (!r.body) return res.end();
    Readable.fromWeb(r.body).on('error', () => res.destroy()).pipe(res);
  } catch (e) {
    if (!res.headersSent) fail(res, 502, 'upstream недоступен'); else res.destroy();
  }
});

app.use((req, res) => fail(res, 404, 'not found'));

app.listen(PORT, () => console.log('luv-backend на порту ' + PORT + (BASE ? ', upstream: ' + BASE : ', UPSTREAM_BASE не задан')));
