'use strict';

/*
 * Seedledger — allotment garden records.
 *
 * One small process that:
 *   - serves the public ledger pages;
 *   - answers the status checks the ledger widgets poll;
 *   - keeps the ledger sync channel open for the group
 *     devices (see lib/seed-sync.js).
 *
 * Configuration comes from config.json next to this file (see
 * config.example.json) or from the environment:
 *   PORT                     listen port assigned by the hosting
 *                            panel; 3000 for local runs
 *   SEEDLEDGER_KEY            group key
 *   SEEDLEDGER_SYNC_PATH      sync channel path
 *                            (default /api/seed-sync)
 */

const http = require('http');
const net = require('net');
const fs = require('fs');
const path = require('path');
const { homePage, routesJson, entriesJson } = require('./lib/entries');
const { handleUpgrade } = require('./lib/seed-sync');
const { handleStream } = require('./lib/seed-stream');

function loadConfig() {
  let file = {};
  try {
    file = JSON.parse(fs.readFileSync(path.join(__dirname, 'config.json'), 'utf8'));
  } catch (_) { /* environment-only configuration is fine */ }
  return {
    port: Number(process.env.PORT || process.env.SEEDLEDGER_PORT || file.port) || 3000,
    groupKey: (process.env.SEEDLEDGER_KEY || file.groupKey || '').trim(),
    syncPath: process.env.SEEDLEDGER_SYNC_PATH || file.syncPath || '/api/seed-sync',
    streamPath: process.env.SEEDLEDGER_STREAM_PATH || file.streamPath || '/api/seed-stream',
  };
}

const config = loadConfig();

const SECURITY_HEADERS = {
  'X-Content-Type-Options': 'nosniff',
  'X-Frame-Options': 'DENY',
  'Referrer-Policy': 'no-referrer',
  'Cache-Control': 'no-store',
};

function sendJson(res, code, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(code, {
    ...SECURITY_HEADERS,
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(body),
  });
  res.end(body);
}

const FAVICON_SVG = '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64">' +
  '<rect width="64" height="64" rx="12" fill="#1f3a3d"/>' +
  '<path d="M32 8v26" stroke="#d8dcc4" stroke-width="4" stroke-linecap="round"/>' +
  '<circle cx="20" cy="38" r="7" fill="#3e7d6b"/>' +
  '<circle cx="32" cy="46" r="7" fill="#5b9a82"/>' +
  '<circle cx="44" cy="38" r="7" fill="#3e7d6b"/>' +
  '<path d="M32 14c6-6 14-6 18-2-3 6-10 9-18 6" fill="#8aa88f"/>' +
  '</svg>';

const ROBOTS_TXT = 'User-agent: *\nAllow: /\nDisallow: /api/\n';

/* ------------------------------------------------------------------ */
/* regional mirror latency sampling                                    */
/*                                                                     */
/* Notice-board mirrors are sampled per carrier network in the    */
/* home region so the widgets can show which mirror is quickest.  */
/* A sample is one TCP connect timing; a timeout or error is      */
/* recorded as a lost sample (ms: null).                          */
/* ------------------------------------------------------------------ */

const MIRROR_TARGETS = [
  ['unicom', '183.95.190.39', 443],
  ['telecom', '61.183.0.31', 443],
  ['mobile', '211.137.78.169', 443],
];
const mirrorSamples = { unicom: [], telecom: [], mobile: [] };

function sampleMirror(name, host, port) {
  const started = Date.now();
  let settled = false;
  const done = (ms) => {
    if (settled) return;
    settled = true;
    const ring = mirrorSamples[name];
    ring.push({ ms, at: new Date().toISOString() });
    if (ring.length > 60) ring.splice(0, ring.length - 60);
  };
  try {
    const sock = net.connect({ host, port });
    sock.setTimeout(2500);
    sock.once('connect', () => { done(Date.now() - started); sock.destroy(); });
    sock.once('timeout', () => { done(null); sock.destroy(); });
    sock.once('error', () => done(null));
  } catch (_) { done(null); }
}

function sampleAllMirrors() {
  for (const [name, host, port] of MIRROR_TARGETS) sampleMirror(name, host, port);
}

const mirrorBootTimer = setTimeout(sampleAllMirrors, 20000);
mirrorBootTimer.unref();
const mirrorTimer = setInterval(sampleAllMirrors, 5 * 60 * 1000);
mirrorTimer.unref();

/* ------------------------------------------------------------------ */
/* http server                                                         */
/* ------------------------------------------------------------------ */

const server = http.createServer((req, res) => {
  const urlPath = (req.url || '/').split('?')[0];
  if (req.method === 'GET' && urlPath === '/') {
    res.writeHead(200, { ...SECURITY_HEADERS, 'Content-Type': 'text/html; charset=utf-8' });
    res.end(homePage());
    return;
  }
  if (req.method === 'GET' && urlPath === '/healthz') {
    sendJson(res, 200, { status: 'ok' });
    return;
  }
  if (req.method === 'GET' && urlPath === '/api/status') {
    sendJson(res, 200, {
      status: 'ok',
      service: 'seedledger',
      version: '1.2.0',
      uptime_seconds: Math.round(process.uptime()),
      time: new Date().toISOString(),
      links: mirrorSamples,
    });
    return;
  }
  if (req.method === 'GET' && urlPath === '/api/routes') {
    sendJson(res, 200, routesJson());
    return;
  }
  if (req.method === 'GET' && urlPath === '/api/entries') {
    sendJson(res, 200, entriesJson());
    return;
  }
  if (req.method === 'GET' && urlPath === '/robots.txt') {
    res.writeHead(200, { ...SECURITY_HEADERS, 'Content-Type': 'text/plain; charset=utf-8' });
    res.end(ROBOTS_TXT);
    return;
  }
  if (req.method === 'GET' && (urlPath === '/favicon.svg' || urlPath === '/favicon.ico')) {
    res.writeHead(200, { ...SECURITY_HEADERS, 'Content-Type': 'image/svg+xml' });
    res.end(FAVICON_SVG);
    return;
  }
  if (urlPath === config.streamPath || urlPath.startsWith(`${config.streamPath}/`)) {
    handleStream(req, res, {
      groupKey: config.groupKey,
      rest: urlPath.slice(config.streamPath.length),
    });
    return;
  }
  if (urlPath === config.syncPath) {
    // Plain (non-upgrade) calls to the sync endpoint get the same
    // public description a device developer would see.
    sendJson(res, 200, {
      channel: 'ledger-sync',
      transport: 'websocket',
      auth: 'group key',
    });
    return;
  }
  sendJson(res, 404, { error: 'not found' });
});

server.on('upgrade', (req, socket, head) => {
  const urlPath = (req.url || '').split('?')[0];
  if (urlPath !== config.syncPath) {
    socket.write('HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n');
    socket.destroy();
    return;
  }
  handleUpgrade(req, socket, head, { groupKey: config.groupKey });
});

server.listen(config.port, '0.0.0.0', () => {
  console.log(`seedledger listening on port ${config.port}`);
});
