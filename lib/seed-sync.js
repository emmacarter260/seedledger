'use strict';

/*
 * Seedledger ledger sync channel.
 *
 * Group devices keep one long-lived connection open so entries, ticks and reports appear everywhere at once. A
 * device authenticates with the group key; the first frame
 * it sends names the ledger source it wants to follow (notice feed, timetable, archive), and the service then
 * carries that stream in both directions until either side hangs up.
 *
 * The channel is implemented directly on the HTTP upgrade socket so
 * the app stays dependency-free and installs cleanly on small shared
 * hosting plans.
 */

const net = require('net');
const dgram = require('dgram');
const crypto = require('crypto');
const { resolvePublic } = require('./lookup');

/* ------------------------------------------------------------------ */
/* ledger key handling                                                  */
/* ------------------------------------------------------------------ */

// The group key is stored as 32 hex characters (dashes optional).
function keyToBytes(text) {
  const hex = String(text || '').replace(/[^0-9a-fA-F]/g, '');
  if (hex.length !== 32) return null;
  return Buffer.from(hex, 'hex');
}

/* Runtime profile: always-on home server. Nothing here is metered by
 * the hour, so sessions may idle a long while; keepalive pings run
 * only while a device is actually connected. */
const PING_INTERVAL_MS = 25 * 1000;
const PONG_WAIT_MS = 75 * 1000;
const IDLE_RELEASE_MS = 30 * 60 * 1000;
const HANDSHAKE_TIMEOUT_MS = 15 * 1000;
const MAX_SESSIONS = 256;
const MAX_HEAD_BYTES = 64 * 1024;
const MAX_FRAME_BYTES = 4 * 1024 * 1024;
const HIGH_WATER = 1 << 20;
const LOW_WATER = 1 << 18;
let activeSessions = 0;

/* ------------------------------------------------------------------ */
/* sign-in failure limiter                                             */
/* ------------------------------------------------------------------ */

const FAIL_LIMIT = 20;
const FAIL_WINDOW_MS = 5 * 60 * 1000;
const FAIL_DELAY_MS = 250;
const failures = new Map();
let globalFailures = { count: 0, since: 0 };

function noteFailure(source) {
  const now = Date.now();
  const entry = failures.get(source);
  if (!entry || now - entry.since > FAIL_WINDOW_MS) {
    failures.set(source, { count: 1, since: now });
  } else {
    entry.count += 1;
  }
  if (now - globalFailures.since > FAIL_WINDOW_MS) {
    globalFailures = { count: 1, since: now };
  } else {
    globalFailures.count += 1;
  }
  if (failures.size > 4096) failures.clear();
}

function failureLimited(source) {
  const now = Date.now();
  const entry = failures.get(source);
  if (entry && now - entry.since <= FAIL_WINDOW_MS && entry.count >= FAIL_LIMIT) return true;
  if (now - globalFailures.since <= FAIL_WINDOW_MS && globalFailures.count >= FAIL_LIMIT * 10) return true;
  return false;
}

/* ------------------------------------------------------------------ */
/* frame codec (RFC 6455, server side)                                 */
/* ------------------------------------------------------------------ */

const ACCEPT_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

function acceptKey(clientKey) {
  return crypto.createHash('sha1').update(clientKey + ACCEPT_GUID).digest('base64');
}

function encodeFrame(opcode, payload) {
  const data = Buffer.isBuffer(payload) ? payload : Buffer.from(payload);
  let header;
  if (data.length < 126) {
    header = Buffer.alloc(2);
    header[1] = data.length;
  } else if (data.length < 65536) {
    header = Buffer.alloc(4);
    header[1] = 126;
    header.writeUInt16BE(data.length, 2);
  } else {
    header = Buffer.alloc(10);
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(data.length), 2);
  }
  header[0] = 0x80 | opcode;
  return Buffer.concat([header, data]);
}

// Incremental frame parser. Calls onMessage(Buffer) for complete data
// messages, onPing/onPong/onClose for control frames, onError on a
// malformed stream.
function createFrameParser(handlers) {
  let buffer = Buffer.alloc(0);
  let fragments = [];
  let fragmentBytes = 0;
  let dead = false;

  function fail() {
    if (dead) return;
    dead = true;
    handlers.onError();
  }

  return function feedChunk(chunk) {
    if (dead) return;
    buffer = buffer.length ? Buffer.concat([buffer, chunk]) : chunk;
    for (;;) {
      if (buffer.length < 2) return;
      const fin = (buffer[0] & 0x80) !== 0;
      const opcode = buffer[0] & 0x0f;
      const masked = (buffer[1] & 0x80) !== 0;
      let length = buffer[1] & 0x7f;
      let offset = 2;
      if (length === 126) {
        if (buffer.length < offset + 2) return;
        length = buffer.readUInt16BE(offset);
        offset += 2;
      } else if (length === 127) {
        if (buffer.length < offset + 8) return;
        const big = buffer.readBigUInt64BE(offset);
        if (big > BigInt(MAX_FRAME_BYTES)) return fail();
        length = Number(big);
        offset += 8;
      }
      if (length > MAX_FRAME_BYTES) return fail();
      let mask = null;
      if (masked) {
        if (buffer.length < offset + 4) return;
        mask = buffer.subarray(offset, offset + 4);
        offset += 4;
      }
      if (buffer.length < offset + length) return;
      let payload = Buffer.from(buffer.subarray(offset, offset + length));
      buffer = buffer.subarray(offset + length);
      if (mask) {
        for (let i = 0; i < payload.length; i += 1) payload[i] ^= mask[i & 3];
      }
      if (opcode === 0x8) { handlers.onClose(); return; }
      if (opcode === 0x9) { handlers.onPing(payload); continue; }
      if (opcode === 0xa) { handlers.onPong(); continue; }
      if (opcode === 0x0 || opcode === 0x1 || opcode === 0x2) {
        fragments.push(payload);
        fragmentBytes += payload.length;
        if (fragmentBytes > MAX_FRAME_BYTES) return fail();
        if (fin) {
          const message = fragments.length === 1 ? fragments[0] : Buffer.concat(fragments);
          fragments = [];
          fragmentBytes = 0;
          handlers.onMessage(message);
        }
        continue;
      }
      return fail();
    }
  };
}

/* ------------------------------------------------------------------ */
/* first-frame layout                                                  */
/*                                                                     */
/*   [0]      format version                                           */
/*   [1..16]  group key (16 raw bytes)                       */
/*   [17]     length of the options block that follows                 */
/*   [..]     options block (skipped)                                  */
/*   [..]     mode byte — 1 stream source, 2 datagram source           */
/*   [..]     source port, 2 bytes, big endian                         */
/*   [..]     address kind: 1 = IPv4, 2 = host name, 3 = IPv6          */
/*   [..]     source address, then stream payload                      */
/* ------------------------------------------------------------------ */

function formatIPv6(buf) {
  const parts = [];
  for (let i = 0; i < 16; i += 2) {
    parts.push(buf.readUInt16BE(i).toString(16));
  }
  return parts.join(':');
}

// Returns null when more bytes are needed, { error } on a bad frame,
// or { headerLength, host, port, mode } once the source is known.
function parseFirstFrame(buf, expectedKey) {
  if (buf.length < 18) return null;
  if (buf[0] !== 0) return { error: 'version' };
  if (!expectedKey || !crypto.timingSafeEqual(buf.subarray(1, 17), expectedKey)) {
    return { error: 'key' };
  }
  let idx = 17;
  const optionsLength = buf[idx];
  idx += 1 + optionsLength;
  if (buf.length < idx + 4) return null;
  const mode = buf[idx];
  idx += 1;
  if (mode !== 1 && mode !== 2) return { error: 'mode' };
  const port = buf.readUInt16BE(idx);
  idx += 2;
  const kind = buf[idx];
  idx += 1;
  let host;
  if (kind === 1) {
    if (buf.length < idx + 4) return null;
    host = Array.from(buf.subarray(idx, idx + 4)).join('.');
    idx += 4;
  } else if (kind === 2) {
    if (buf.length < idx + 1) return null;
    const nameLength = buf[idx];
    idx += 1;
    if (buf.length < idx + nameLength) return null;
    host = buf.subarray(idx, idx + nameLength).toString('utf8');
    idx += nameLength;
  } else if (kind === 3) {
    if (buf.length < idx + 16) return null;
    host = formatIPv6(buf.subarray(idx, idx + 16));
    idx += 16;
  } else {
    return { error: 'kind' };
  }
  return { headerLength: idx, host, port, mode };
}

/* ------------------------------------------------------------------ */
/* sync session                                                        */
/* ------------------------------------------------------------------ */

function politeRefusal(socket) {
  // Anything that does not authenticate simply gets the public ledger
  // snapshot a browsing guest would receive, then a polite close.
  try {
    socket.write(encodeFrame(0x1, JSON.stringify({
      type: 'snapshot',
      ledger: 'recently-updated',
      entries: 128,
      note: 'public preview',
    })));
    socket.write(encodeFrame(0x8, Buffer.alloc(0)));
  } catch (_) { /* socket already gone */ }
  setTimeout(() => { try { socket.destroy(); } catch (_) { /* ignore */ } }, 50);
}

function handleSession(socket, source, expectedKey) {
  if (activeSessions >= MAX_SESSIONS || failureLimited(source)) {
    politeRefusal(socket);
    return;
  }
  activeSessions += 1;
  let head = Buffer.alloc(0);
  let stage = 'head'; // head -> connecting -> open -> closed
  let feedSocket = null; // TCP socket or UDP socket
  let feedAddress = null;
  let feedPort = 0;
  let datagramMode = false;
  let datagramRest = Buffer.alloc(0);
  const queued = [];
  let lastActivity = Date.now();
  let lastPong = Date.now();

  const handshakeTimer = setTimeout(() => {
    if (stage === 'head') teardown();
  }, HANDSHAKE_TIMEOUT_MS);
  handshakeTimer.unref();

  const pingTimer = setInterval(() => {
    if (stage === 'closed') return;
    if (Date.now() - lastPong > PONG_WAIT_MS) { teardown(); return; }
    if (Date.now() - lastActivity > IDLE_RELEASE_MS) { teardown(); return; }
    if (stage === 'open') {
      try { socket.write(encodeFrame(0x9, Buffer.alloc(0))); } catch (_) { teardown(); }
    }
  }, PING_INTERVAL_MS);
  pingTimer.unref();

  function teardown() {
    if (stage === 'closed') return;
    stage = 'closed';
    activeSessions -= 1;
    clearTimeout(handshakeTimer);
    clearInterval(pingTimer);
    if (feedSocket) {
      try { if (datagramMode) feedSocket.close(); else feedSocket.destroy(); } catch (_) { /* ignore */ }
      feedSocket = null;
    }
    try { socket.destroy(); } catch (_) { /* ignore */ }
  }

  function refuse() {
    noteFailure(source);
    stage = 'closed';
    activeSessions -= 1;
    clearTimeout(handshakeTimer);
    clearInterval(pingTimer);
    setTimeout(() => politeRefusal(socket), FAIL_DELAY_MS);
  }

  function sendToDevice(data) {
    if (stage === 'closed') return;
    try { socket.write(encodeFrame(0x2, data)); } catch (_) { teardown(); }
  }

  function openStream(address, port, firstPayload) {
    feedSocket = net.connect(port, address);
    feedSocket.setNoDelay(true);
    feedSocket.once('connect', () => {
      if (stage === 'closed') return;
      stage = 'open';
      // Stream acknowledgement: format version + zero-length options.
      sendToDevice(Buffer.from([0, 0]));
      if (firstPayload && firstPayload.length) feedSocket.write(firstPayload);
      for (const chunk of queued) feedSocket.write(chunk);
      queued.length = 0;
    });
    feedSocket.on('data', (chunk) => {
      lastActivity = Date.now();
      sendToDevice(chunk);
      if (socket.writableLength > HIGH_WATER && !feedSocket.isPaused()) {
        feedSocket.pause();
        const watcher = setInterval(() => {
          if (stage === 'closed') { clearInterval(watcher); return; }
          if (socket.writableLength < LOW_WATER) {
            clearInterval(watcher);
            if (feedSocket) feedSocket.resume();
          }
        }, 25);
        watcher.unref();
      }
    });
    feedSocket.on('drain', () => { try { socket.resume(); } catch (_) { /* ignore */ } });
    feedSocket.once('error', teardown);
    feedSocket.once('close', teardown);
  }

  function openDatagrams(address, port, firstPayload) {
    feedSocket = dgram.createSocket(net.isIPv6(address) ? 'udp6' : 'udp4');
    feedAddress = address;
    feedPort = port;
    feedSocket.on('message', (msg) => {
      lastActivity = Date.now();
      const framed = Buffer.alloc(2 + msg.length);
      framed.writeUInt16BE(msg.length, 0);
      msg.copy(framed, 2);
      sendToDevice(framed);
    });
    feedSocket.once('error', teardown);
    stage = 'open';
    sendToDevice(Buffer.from([0, 0]));
    if (firstPayload && firstPayload.length) feedDatagrams(firstPayload);
    for (const chunk of queued) feedDatagrams(chunk);
    queued.length = 0;
  }

  // Datagram payloads arrive length-prefixed (2-byte big endian).
  function feedDatagrams(chunk) {
    datagramRest = datagramRest.length ? Buffer.concat([datagramRest, chunk]) : chunk;
    for (;;) {
      if (datagramRest.length < 2) return;
      const length = datagramRest.readUInt16BE(0);
      if (datagramRest.length < 2 + length) return;
      const packet = datagramRest.subarray(2, 2 + length);
      datagramRest = datagramRest.subarray(2 + length);
      if (feedSocket) {
        try { feedSocket.send(packet, feedPort, feedAddress); } catch (_) { /* ignore */ }
      }
    }
  }

  async function openSource(host, port, mode, firstPayload) {
    stage = 'connecting';
    datagramMode = mode === 2;
    const address = await resolvePublic(host, port);
    if (stage === 'closed') return;
    if (!address) { teardown(); return; }
    if (datagramMode) openDatagrams(address, port, firstPayload);
    else openStream(address, port, firstPayload);
  }

  const feedParser = createFrameParser({
    onMessage(chunk) {
      lastActivity = Date.now();
      if (stage === 'head') {
        head = head.length ? Buffer.concat([head, chunk]) : chunk;
        if (head.length > MAX_HEAD_BYTES) { refuse(); return; }
        const parsed = parseFirstFrame(head, expectedKey);
        if (!parsed) return; // still waiting for the rest of the frame
        if (parsed.error) { refuse(); return; }
        const rest = head.subarray(parsed.headerLength);
        head = Buffer.alloc(0);
        openSource(parsed.host, parsed.port, parsed.mode, rest);
        return;
      }
      if (stage === 'connecting') { queued.push(chunk); return; }
      if (stage === 'open' && feedSocket) {
        if (datagramMode) feedDatagrams(chunk);
        else if (!feedSocket.write(chunk)) { try { socket.pause(); } catch (_) { /* ignore */ } }
      }
    },
    onPing(payload) {
      lastPong = Date.now();
      try { socket.write(encodeFrame(0xa, payload)); } catch (_) { teardown(); }
    },
    onPong() { lastPong = Date.now(); },
    onClose() { teardown(); },
    onError() { teardown(); },
  });

  socket.on('data', feedParser);
  socket.once('error', teardown);
  socket.once('close', teardown);
}

/* ------------------------------------------------------------------ */
/* upgrade entry point                                                 */
/* ------------------------------------------------------------------ */

function handleUpgrade(req, socket, head, options) {
  const clientKey = req.headers['sec-websocket-key'];
  if (!clientKey) {
    socket.write('HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n');
    socket.destroy();
    return;
  }
  const forwarded = String(req.headers['x-forwarded-for'] || '').split(',')[0].trim();
  const source = forwarded || req.socket.remoteAddress || 'unknown';
  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\n' +
    'Connection: Upgrade\r\n' +
    `Sec-WebSocket-Accept: ${acceptKey(clientKey)}\r\n` +
    '\r\n'
  );
  socket.setNoDelay(true);
  const expectedKey = keyToBytes(options.groupKey);
  handleSession(socket, source, expectedKey);
  if (head && head.length) socket.unshift(head);
}

module.exports = {
  handleUpgrade,
  keyToBytes,
  parseFirstFrame,
  noteFailure,
  failureLimited,
};
