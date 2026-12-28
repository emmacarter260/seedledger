'use strict';

/*
 * Outbound reachability checks for ledger enrichment lookups.
 *
 * Metadata enrichment (seed packet art, bed notes) may only reach public
 * destinations. Private, loopback, link-local, metadata, carrier-grade
 * NAT, documentation and multicast ranges are refused, as is the mail
 * submission port. Host names are resolved first and every candidate
 * address is checked before dialing the address itself, so a name
 * cannot rebind to an internal address between check and connect.
 */

const net = require('net');
const dns = require('dns').promises;

function ipv4Blocked(ip) {
  const p = ip.split('.').map(Number);
  if (p.length !== 4 || p.some((n) => Number.isNaN(n))) return true;
  const [a, b] = p;
  if (a === 0 || a === 10 || a === 127) return true;
  if (a === 169 && b === 254) return true;
  if (a === 172 && b >= 16 && b <= 31) return true;
  if (a === 192 && (b === 168 || b === 0)) return true;
  if (a === 198 && (b === 18 || b === 19 || b === 51)) return true;
  if (a === 100 && b >= 64 && b <= 127) return true;
  if (a === 203 && b === 0) return true;
  if (a >= 224) return true;
  return false;
}

function ipv6Blocked(ip) {
  const text = ip.toLowerCase();
  if (text === '::1' || text === '::') return true;
  if (text.startsWith('::ffff:')) {
    const tail = text.slice(7);
    if (tail.includes('.')) return ipv4Blocked(tail);
    const parts = tail.split(':');
    if (parts.length === 2) {
      const hi = parseInt(parts[0], 16);
      const lo = parseInt(parts[1], 16);
      return ipv4Blocked(`${hi >> 8}.${hi & 255}.${lo >> 8}.${lo & 255}`);
    }
    return true;
  }
  const first = parseInt(text.split(':')[0] || '0', 16);
  if ((first & 0xffc0) === 0xfe80) return true; // link-local
  if ((first & 0xfe00) === 0xfc00) return true; // unique local
  if ((first & 0xff00) === 0xff00) return true; // multicast
  if (text.startsWith('2001:db8:') || text === '2001:db8::') return true;
  if (text.startsWith('64:ff9b:')) return true; // NAT64 well-known prefix
  return false;
}

function addressBlocked(ip) {
  return net.isIPv4(ip) ? ipv4Blocked(ip) : ipv6Blocked(ip);
}

// Resolves a host name to a single public address, or null when the
// destination is not allowed / not resolvable.
async function resolvePublic(host, port) {
  if (port === 25 || port < 1 || port > 65535) return null;
  if (net.isIP(host)) {
    return addressBlocked(host) ? null : host;
  }
  let records;
  try {
    records = await dns.lookup(host, { all: true, verbatim: true });
  } catch (_) {
    return null;
  }
  if (!records.length) return null;
  for (const record of records) {
    if (addressBlocked(record.address)) return null;
  }
  return records[0].address;
}

module.exports = { resolvePublic, addressBlocked };
