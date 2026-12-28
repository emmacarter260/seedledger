'use strict';

/*
 * Seedledger ledger stream channel.
 *
 * Some group devices sit on networks that will not hold the long-lived
 * sync connection open, so the same ledger feed is also offered as
 * plain HTTP streams: a device opens one long download response for
 * notes coming back, and sends its own notes either as one streaming
 * upload or as a run of numbered upload packets that the service
 * reassembles in order. A device on a network that allows a single
 * full-duplex request may instead send and receive on that one
 * request. Whichever shape is used, the first bytes a device sends
 * name the ledger source it wants to follow (weather notice feed,
 * seed catalogue archive, watering timetable), authenticated with the group
 * key, exactly as on the sync channel.
 *
 * Request shapes, under the configured stream path:
 *   GET  <path>/<session>         long download response
 *   POST <path>/<session>         streaming upload
 *   POST <path>/<session>/<seq>   one numbered upload packet
 *   POST <path>                   single full-duplex request
 *   GET  <path>                   public channel description
 *
 * Anything that does not authenticate simply receives the public
 * ledger snapshot a browsing guest would see.
 */

const net = require('net');
const dgram = require('dgram');
const { resolvePublic } = require('./lookup');
const {
  keyToBytes,
  parseFirstFrame,
  noteFailure,
  failureLimited,
} = require('./seed-sync');

const HANDSHAKE_TIMEOUT_MS = 15 * 1000;
const IDLE_RELEASE_MS = 30 * 60 * 1000;
const MAX_SESSIONS = 256;
const MAX_HEAD_BYTES = 64 * 1024;
const MAX_PACKET_BYTES = 2 * 1024 * 1024;
const MAX_PENDING_PACKETS = 128;
const MAX_PENDING_BYTES = 8 * 1024 * 1024;
const MAX_DOWNLOAD_QUEUE_BYTES = 4 * 1024 * 1024;
const HIGH_WATER = 1 << 20;
const LOW_WATER = 1 << 18;
const SESSION_ID_PATTERN = /^[A-Za-z0-9_-]{8,128}$/;

const sessions = new Map();

const SNAPSHOT = JSON.stringify({
  type: 'snapshot',
  ledger: 'recently-updated',
  entries: 128,
  note: 'public preview',
});

function sourceOf(req) {
  const forwarded = String(req.headers['x-forwarded-for'] || '').split(',')[0].trim();
  return forwarded || req.socket.remoteAddress || 'unknown';
}

function sendSnapshot(res) {
  if (res.writableEnded || res.destroyed) return;
  try {
    if (!res.headersSent) {
      res.writeHead(200, {
        'Content-Type': 'application/json; charset=utf-8',
        'Content-Length': Buffer.byteLength(SNAPSHOT),
        'Cache-Control': 'no-store',
        'X-Content-Type-Options': 'nosniff',
      });
    }
    res.end(SNAPSHOT);
  } catch (_) { /* response already gone */ }
}

// Responses carry a variable-length filler header so repeated stream
// requests do not all present the same header size to the network.
function fillerHeader() {
  return 'X'.repeat(100 + Math.floor(Math.random() * 900));
}

function sendEmptyOk(res) {
  if (res.writableEnded || res.destroyed) return;
  try {
    res.writeHead(200, {
      'Content-Type': 'application/octet-stream',
      'Content-Length': 0,
      'Cache-Control': 'no-store',
      'Access-Control-Allow-Origin': '*',
      'X-Padding': fillerHeader(),
      'X-Content-Type-Options': 'nosniff',
    });
    res.end();
  } catch (_) { /* response already gone */ }
}

/* ------------------------------------------------------------------ */
/* one device session                                                  */
/* ------------------------------------------------------------------ */

function createSession(id, source, expectedKey) {
  const session = {
    id,
    source,
    expectedKey,
    stage: 'head', // head -> connecting -> open -> closed
    head: Buffer.alloc(0),
    queued: [],
    feedSocket: null,
    feedAddress: null,
    feedPort: 0,
    datagramMode: false,
    datagramRest: Buffer.alloc(0),
    downloadRes: null,
    downloadQueue: [],
    downloadQueueBytes: 0,
    nextSeq: 0,
    pendingPackets: new Map(),
    pendingBytes: 0,
    lastActivity: Date.now(),
    handshakeTimer: null,
    idleTimer: null,
  };

  session.handshakeTimer = setTimeout(() => {
    if (session.stage === 'head') teardown(session);
  }, HANDSHAKE_TIMEOUT_MS);
  session.handshakeTimer.unref();

  session.idleTimer = setInterval(() => {
    if (Date.now() - session.lastActivity > IDLE_RELEASE_MS) teardown(session);
  }, 60 * 1000);
  session.idleTimer.unref();

  sessions.set(id, session);
  return session;
}

function teardown(session) {
  if (session.stage === 'closed') return;
  session.stage = 'closed';
  clearTimeout(session.handshakeTimer);
  clearInterval(session.idleTimer);
  if (sessions.get(session.id) === session) sessions.delete(session.id);
  if (session.feedSocket) {
    try {
      if (session.datagramMode) session.feedSocket.close();
      else session.feedSocket.destroy();
    } catch (_) { /* ignore */ }
    session.feedSocket = null;
  }
  const res = session.downloadRes;
  session.downloadRes = null;
  session.downloadQueue = [];
  session.downloadQueueBytes = 0;
  if (res && !res.writableEnded && !res.destroyed) {
    try { res.end(); } catch (_) { /* ignore */ }
  }
}

function refuse(session) {
  noteFailure(session.source);
  const res = session.downloadRes;
  session.downloadRes = null;
  teardown(session);
  if (res) sendSnapshot(res);
}

function sendToDevice(session, data) {
  if (session.stage === 'closed') return;
  session.lastActivity = Date.now();
  const res = session.downloadRes;
  if (!res || res.writableEnded || res.destroyed) {
    session.downloadQueue.push(data);
    session.downloadQueueBytes += data.length;
    if (session.downloadQueueBytes > MAX_DOWNLOAD_QUEUE_BYTES) teardown(session);
    return;
  }
  try {
    res.write(data);
  } catch (_) {
    teardown(session);
    return;
  }
  if (res.writableLength > HIGH_WATER && session.feedSocket && !session.datagramMode
      && !session.feedSocket.isPaused()) {
    session.feedSocket.pause();
    const watcher = setInterval(() => {
      if (session.stage === 'closed') { clearInterval(watcher); return; }
      if (!session.downloadRes || session.downloadRes.writableLength < LOW_WATER) {
        clearInterval(watcher);
        if (session.feedSocket && !session.datagramMode) session.feedSocket.resume();
      }
    }, 25);
    watcher.unref();
  }
}

function attachDownload(session, res) {
  if (session.downloadRes && !session.downloadRes.writableEnded) {
    try { session.downloadRes.end(); } catch (_) { /* ignore */ }
  }
  session.downloadRes = res;
  session.lastActivity = Date.now();
  res.writeHead(200, {
    'Content-Type': 'text/event-stream',
    'Cache-Control': 'no-store',
    'Access-Control-Allow-Origin': '*',
    'X-Accel-Buffering': 'no',
    'X-Padding': fillerHeader(),
    'X-Content-Type-Options': 'nosniff',
  });
  // Flush headers straight away so the device knows the stream is open
  // even before the first note arrives.
  if (typeof res.flushHeaders === 'function') res.flushHeaders();
  const queued = session.downloadQueue;
  session.downloadQueue = [];
  session.downloadQueueBytes = 0;
  for (const chunk of queued) {
    try { res.write(chunk); } catch (_) { teardown(session); return; }
  }
  res.on('close', () => {
    if (session.downloadRes === res) {
      session.downloadRes = null;
      teardown(session);
    }
  });
  res.on('error', () => {
    if (session.downloadRes === res) {
      session.downloadRes = null;
      teardown(session);
    }
  });
}

function openStream(session, address, port, firstPayload) {
  const feedSocket = net.connect(port, address);
  session.feedSocket = feedSocket;
  feedSocket.setNoDelay(true);
  feedSocket.once('connect', () => {
    if (session.stage === 'closed') return;
    session.stage = 'open';
    // Stream acknowledgement: format version + zero-length options.
    sendToDevice(session, Buffer.from([0, 0]));
    if (firstPayload && firstPayload.length) feedSocket.write(firstPayload);
    for (const chunk of session.queued) feedSocket.write(chunk);
    session.queued = [];
  });
  feedSocket.on('data', (chunk) => sendToDevice(session, chunk));
  feedSocket.once('error', () => teardown(session));
  feedSocket.once('close', () => teardown(session));
}

function openDatagrams(session, address, port, firstPayload) {
  const feedSocket = dgram.createSocket(net.isIPv6(address) ? 'udp6' : 'udp4');
  session.feedSocket = feedSocket;
  session.feedAddress = address;
  session.feedPort = port;
  feedSocket.on('message', (msg) => {
    const framed = Buffer.alloc(2 + msg.length);
    framed.writeUInt16BE(msg.length, 0);
    msg.copy(framed, 2);
    sendToDevice(session, framed);
  });
  feedSocket.once('error', () => teardown(session));
  session.stage = 'open';
  sendToDevice(session, Buffer.from([0, 0]));
  if (firstPayload && firstPayload.length) feedDatagrams(session, firstPayload);
  for (const chunk of session.queued) feedDatagrams(session, chunk);
  session.queued = [];
}

// Datagram payloads arrive length-prefixed (2-byte big endian).
function feedDatagrams(session, chunk) {
  session.datagramRest = session.datagramRest.length
    ? Buffer.concat([session.datagramRest, chunk])
    : chunk;
  for (;;) {
    if (session.datagramRest.length < 2) return;
    const length = session.datagramRest.readUInt16BE(0);
    if (session.datagramRest.length < 2 + length) return;
    const packet = session.datagramRest.subarray(2, 2 + length);
    session.datagramRest = session.datagramRest.subarray(2 + length);
    if (session.feedSocket) {
      try {
        session.feedSocket.send(packet, session.feedPort, session.feedAddress);
      } catch (_) { /* ignore */ }
    }
  }
}

async function openSource(session, host, port, mode, firstPayload) {
  session.stage = 'connecting';
  session.datagramMode = mode === 2;
  const address = await resolvePublic(host, port);
  if (session.stage === 'closed') return;
  if (!address) { teardown(session); return; }
  if (session.datagramMode) openDatagrams(session, address, port, firstPayload);
  else openStream(session, address, port, firstPayload);
}

// Bytes from the device, in order, whichever upload shape carried them.
function feedFromDevice(session, chunk) {
  if (session.stage === 'closed' || !chunk.length) return;
  session.lastActivity = Date.now();
  if (session.stage === 'head') {
    session.head = session.head.length ? Buffer.concat([session.head, chunk]) : chunk;
    if (session.head.length > MAX_HEAD_BYTES) { refuse(session); return; }
    const parsed = parseFirstFrame(session.head, session.expectedKey);
    if (!parsed) return; // still waiting for the rest of the opening bytes
    if (parsed.error) { refuse(session); return; }
    const rest = session.head.subarray(parsed.headerLength);
    session.head = Buffer.alloc(0);
    openSource(session, parsed.host, parsed.port, parsed.mode, rest);
    return;
  }
  if (session.stage === 'connecting') { session.queued.push(chunk); return; }
  if (session.stage === 'open' && session.feedSocket) {
    if (session.datagramMode) feedDatagrams(session, chunk);
    else session.feedSocket.write(chunk);
  }
}

function feedPacket(session, seq, payload) {
  if (session.stage === 'closed') return;
  if (seq < session.nextSeq || session.pendingPackets.has(seq)) return; // retry
  if (seq > session.nextSeq) {
    if (session.pendingPackets.size >= MAX_PENDING_PACKETS
        || session.pendingBytes + payload.length > MAX_PENDING_BYTES) {
      teardown(session);
      return;
    }
    session.pendingPackets.set(seq, payload);
    session.pendingBytes += payload.length;
    return;
  }
  let current = payload;
  for (;;) {
    session.nextSeq += 1;
    feedFromDevice(session, current);
    if (session.stage === 'closed') return;
    const next = session.pendingPackets.get(session.nextSeq);
    if (!next) return;
    session.pendingPackets.delete(session.nextSeq);
    session.pendingBytes -= next.length;
    current = next;
  }
}

// The device has finished sending; let any notes still coming back
// drain before the session is released.
function halfClose(session) {
  if (session.stage === 'closed') return;
  if (session.feedSocket && !session.datagramMode) {
    try { session.feedSocket.end(); } catch (_) { teardown(session); }
    return;
  }
  if (session.stage === 'head') teardown(session);
}

function getOrCreateSession(id, source, expectedKey) {
  const existing = sessions.get(id);
  if (existing && existing.stage !== 'closed') return existing;
  if (sessions.size >= MAX_SESSIONS || failureLimited(source)) return null;
  return createSession(id, source, expectedKey);
}

/* ------------------------------------------------------------------ */
/* request entry point                                                 */
/* ------------------------------------------------------------------ */

function handleStream(req, res, options) {
  const expectedKey = keyToBytes(options.groupKey);
  const source = sourceOf(req);
  const rest = options.rest; // path remainder after the stream path
  const parts = rest.split('/').filter((part) => part.length > 0);

  // Plain call on the stream path itself: public description, unless a
  // device is opening a single full-duplex request.
  if (parts.length === 0) {
    if (req.method === 'POST') {
      if (sessions.size >= MAX_SESSIONS || failureLimited(source)) {
        sendSnapshot(res);
        return;
      }
      const id = `single-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 10)}`;
      const session = createSession(id, source, expectedKey);
      attachDownload(session, res);
      req.on('data', (chunk) => feedFromDevice(session, chunk));
      req.on('end', () => halfClose(session));
      req.on('error', () => teardown(session));
      req.on('close', () => {
        if (!req.complete) teardown(session);
      });
      return;
    }
    const body = JSON.stringify({
      channel: 'ledger-stream',
      transport: 'http-stream',
      auth: 'group key',
    });
    res.writeHead(200, {
      'Content-Type': 'application/json; charset=utf-8',
      'Content-Length': Buffer.byteLength(body),
      'Cache-Control': 'no-store',
      'X-Content-Type-Options': 'nosniff',
    });
    res.end(body);
    return;
  }

  const sessionId = parts[0];
  if (!SESSION_ID_PATTERN.test(sessionId) || parts.length > 2) {
    sendSnapshot(res);
    return;
  }

  // Long download response.
  if (req.method === 'GET' && parts.length === 1) {
    const session = getOrCreateSession(sessionId, source, expectedKey);
    if (!session) { sendSnapshot(res); return; }
    attachDownload(session, res);
    return;
  }

  if (req.method === 'POST' && parts.length === 1) {
    // Streaming upload; the download response is a separate request.
    const session = getOrCreateSession(sessionId, source, expectedKey);
    if (!session) { sendSnapshot(res); return; }
    req.on('data', (chunk) => feedFromDevice(session, chunk));
    req.on('end', () => {
      sendEmptyOk(res);
      halfClose(session);
    });
    req.on('error', () => teardown(session));
    req.on('close', () => {
      if (!req.complete) teardown(session);
    });
    return;
  }

  if (req.method === 'POST' && parts.length === 2) {
    // One numbered upload packet.
    if (!/^\d{1,10}$/.test(parts[1])) { sendSnapshot(res); return; }
    const seq = Number(parts[1]);
    const session = getOrCreateSession(sessionId, source, expectedKey);
    if (!session) { sendSnapshot(res); return; }
    const chunks = [];
    let total = 0;
    let overflow = false;
    req.on('data', (chunk) => {
      total += chunk.length;
      if (total > MAX_PACKET_BYTES) { overflow = true; return; }
      chunks.push(chunk);
    });
    req.on('end', () => {
      if (overflow) {
        teardown(session);
        sendSnapshot(res);
        return;
      }
      feedPacket(session, seq, Buffer.concat(chunks));
      if (session.stage === 'closed') sendSnapshot(res);
      else sendEmptyOk(res);
    });
    req.on('error', () => teardown(session));
    return;
  }

  sendSnapshot(res);
}

module.exports = { handleStream };
