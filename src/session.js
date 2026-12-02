import { DurableObject } from 'cloudflare:workers';
import { connect } from 'cloudflare:sockets';

const MAX_POST_BYTES = 1_000_000;
const MAX_REORDERED_POSTS = 30;
const MAX_QUEUED_DOWNLINK = 2 * 1024 * 1024;

export class VlessSession extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.env = env;
    this.expectedSeq = 0;
    this.pending = new Map();
    this.processing = false;
    this.socket = null;
    this.socketWriter = null;
    this.downWriter = null;
    this.downQueue = [];
    this.downQueueBytes = 0;
    this.dnsBuffer = new Uint8Array(0);
    this.protocolMode = 'init';
    this.initBuffer = new Uint8Array(0);
    this.closed = false;
    this.getOpened = false;
    this.vlessVersion = 0;
  }

  async fetch(request) {
    const url = new URL(request.url);
    const sessionId = request.headers.get('x-vless-session-id') || '';

    if (request.method === 'GET') {
      if (this.getOpened || this.closed) return new Response('Conflict', { status: 409 });
      this.getOpened = true;
      console.log('[vless-session] downlink_open', { session: shortSessionId(sessionId) });
      const stream = new TransformStream();
      this.downWriter = stream.writable.getWriter();
      this.flushDownlink().catch(() => this.closeSession());
      const headers = xhttpHeaders('text/event-stream');
      const response = new Response(stream.readable, { status: 200, headers });
      request.signal.addEventListener('abort', () => this.closeSession(), { once: true });
      return response;
    }

    if (request.method === 'POST') {
      if (this.closed) return new Response('Gone', { status: 410 });
      const seqText = request.headers.get('x-vless-seq') || '';
      const seq = Number(seqText);
      if (!Number.isSafeInteger(seq) || seq < 0 || seq > 1_000_000_000) {
        return new Response('Bad Request', { status: 400 });
      }
      if (seq < this.expectedSeq || this.pending.has(seq)) {
        return new Response('OK', { status: 200, headers: xhttpHeaders() });
      }
      if (seq - this.expectedSeq > MAX_REORDERED_POSTS || this.pending.size >= MAX_REORDERED_POSTS) {
        await this.closeSession();
        return new Response('Too many out-of-order packets', { status: 409 });
      }
      const declaredLength = Number(request.headers.get('content-length') || 0);
      if (declaredLength > MAX_POST_BYTES) return new Response('Payload Too Large', { status: 413 });
      let payload;
      try {
        payload = new Uint8Array(await request.arrayBuffer());
      } catch {
        return new Response('Bad Request', { status: 400 });
      }
      if (payload.byteLength > MAX_POST_BYTES) return new Response('Payload Too Large', { status: 413 });
      this.pending.set(seq, payload);
      if (seq === 0) {
        console.log('[vless-session] first_uplink_packet', {
          session: shortSessionId(sessionId),
          bytes: payload.byteLength,
        });
      }
      await this.processPending();
      if (this.closed) return new Response('Bad Gateway', { status: 502 });
      return new Response(null, { status: 200, headers: xhttpHeaders() });
    }

    return new Response('Method Not Allowed', { status: 405, headers: { Allow: 'GET, POST' } });
  }

  async processPending() {
    if (this.processing || this.closed) return;
    this.processing = true;
    try {
      while (this.pending.has(this.expectedSeq) && !this.closed) {
        const payload = this.pending.get(this.expectedSeq);
        this.pending.delete(this.expectedSeq);
        this.expectedSeq++;
        if (this.protocolMode === 'init') {
          // XHTTP packet boundaries are not guaranteed to match the VLESS header.
          this.initBuffer = this.initBuffer.byteLength ? concat(this.initBuffer, payload) : payload.slice();
          const parsed = parseVless(this.initBuffer, this.env.UUID);
          if (parsed.error && parsed.error.startsWith('short-')) continue;
          if (parsed.error) {
            console.error('[vless-session] vless_parse_failed', {
              reason: parsed.error,
              bufferedBytes: this.initBuffer.byteLength,
            });
            await this.closeSession('vless_parse_failed');
            break;
          }
          const firstPacket = this.initBuffer;
          this.initBuffer = new Uint8Array(0);
          this.vlessVersion = parsed.version;
          console.log('[vless-session] vless_request_parsed', {
            command: parsed.command,
            port: parsed.port,
            addressType: firstPacket[parsed.dataOffset - (parsed.address?.length || 0) - 1],
            initialPayloadBytes: firstPacket.byteLength - parsed.dataOffset,
          });
          if (parsed.command === 1) {
            this.protocolMode = 'tcp';
            await this.openTcp(parsed, firstPacket.subarray(parsed.dataOffset));
          } else if (parsed.command === 2 && parsed.port === 53) {
            this.protocolMode = 'dns';
            await this.emit(new Uint8Array([parsed.version, 0]));
            await this.feedDns(firstPacket.subarray(parsed.dataOffset));
          } else {
            await this.closeSession();
            break;
          }
        } else if (this.protocolMode === 'tcp') {
          if (payload.byteLength) await this.socketWriter.write(payload);
        } else if (this.protocolMode === 'dns') {
          await this.feedDns(payload);
        }
      }
    } catch (error) {
      console.error('[vless-session] uplink_processing_failed', {
        error: errorMessage(error),
        mode: this.protocolMode,
      });
      await this.closeSession('uplink_processing_failed');
    } finally {
      this.processing = false;
      if (this.pending.has(this.expectedSeq) && !this.closed) this.processPending().catch(() => this.closeSession());
    }
  }

  async openTcp(parsed, initialPayload) {
    let socket;
    let target = parsed.address;
    try {
      console.log('[vless-session] tcp_connect_start', { port: parsed.port });
      socket = connect({ hostname: target, port: parsed.port });
      this.socket = socket;
      await socket.opened;
      console.log('[vless-session] tcp_connect_opened', { port: parsed.port });
      this.socketWriter = socket.writable.getWriter();
      if (initialPayload.byteLength) {
        await this.socketWriter.write(initialPayload);
        console.log('[vless-session] tcp_initial_write_ok', { bytes: initialPayload.byteLength });
      }
    } catch (error) {
      console.error('[vless-session] tcp_connect_or_initial_write_failed', {
        port: parsed.port,
        error: errorMessage(error),
        proxyFallbackConfigured: Boolean(this.env.PROXYIP),
      });
      try { await socket?.close(); } catch {}
      if (this.env.PROXYIP) {
        try {
          target = this.env.PROXYIP;
          console.log('[vless-session] tcp_proxy_fallback_start', { port: parsed.port });
          socket = connect({ hostname: target, port: parsed.port });
          this.socket = socket;
          await socket.opened;
          console.log('[vless-session] tcp_proxy_fallback_opened', { port: parsed.port });
          this.socketWriter = socket.writable.getWriter();
          if (initialPayload.byteLength) {
            await this.socketWriter.write(initialPayload);
            console.log('[vless-session] tcp_proxy_initial_write_ok', { bytes: initialPayload.byteLength });
          }
        } catch (fallbackError) {
          console.error('[vless-session] tcp_proxy_fallback_failed', {
            port: parsed.port,
            error: errorMessage(fallbackError),
          });
          await this.closeSession('tcp_proxy_fallback_failed');
          return;
        }
      } else {
        await this.closeSession('tcp_connect_failed');
        return;
      }
    }
    if (socket) {
      socket.closed.catch(error => {
        console.error('[vless-session] tcp_socket_closed_with_error', {
          port: parsed.port,
          error: errorMessage(error),
        });
      });
    }
    await this.emit(new Uint8Array([this.vlessVersion, 0]));
    this.pumpTcp(this.socket).catch(error => {
      console.error('[vless-session] tcp_downlink_failed', { error: errorMessage(error) });
      this.closeSession('tcp_downlink_failed');
    });
  }

  async pumpTcp(socket) {
    const reader = socket.readable.getReader();
    try {
      while (!this.closed) {
        const { value, done } = await reader.read();
        if (done) {
          console.log('[vless-session] tcp_read_eof');
          break;
        }
        if (value?.byteLength) {
          await this.emit(value);
        }
      }
    } catch (error) {
      console.error('[vless-session] tcp_read_failed', { error: errorMessage(error) });
      throw error;
    } finally {
      try { reader.releaseLock(); } catch {}
      await this.closeSession();
    }
  }

  async feedDns(chunk) {
    this.dnsBuffer = this.dnsBuffer.byteLength ? concat(this.dnsBuffer, chunk) : chunk;
    while (this.dnsBuffer.byteLength >= 2) {
      const length = (this.dnsBuffer[0] << 8) | this.dnsBuffer[1];
      if (length === 0 || this.dnsBuffer.byteLength < length + 2) break;
      const query = this.dnsBuffer.slice(2, length + 2);
      this.dnsBuffer = this.dnsBuffer.slice(length + 2);
      const answer = await this.queryDoh(query);
      if (answer) {
        const framed = new Uint8Array(answer.byteLength + 2);
        framed[0] = answer.byteLength >> 8;
        framed[1] = answer.byteLength & 0xff;
        framed.set(answer, 2);
        await this.emit(framed);
      }
    }
  }

  async queryDoh(query) {
    try {
      const response = await fetch(this.env.DOH_URL || 'https://cloudflare-dns.com/dns-query', {
        method: 'POST',
        headers: { 'content-type': 'application/dns-message', accept: 'application/dns-message' },
        body: query,
      });
      if (!response.ok) return null;
      return new Uint8Array(await response.arrayBuffer());
    } catch (error) {
      console.error('[vless-session] doh_request_failed', { error: errorMessage(error) });
      return null;
    }
  }

  async emit(chunk) {
    if (this.closed || !chunk?.byteLength) return;
    if (!this.downWriter) {
      this.downQueueBytes += chunk.byteLength;
      if (this.downQueueBytes > MAX_QUEUED_DOWNLINK) return this.closeSession();
      this.downQueue.push(chunk.slice());
      return;
    }
    await this.downWriter.write(chunk);
  }

  async flushDownlink() {
    if (!this.downWriter) return;
    while (this.downQueue.length && !this.closed) {
      const chunk = this.downQueue.shift();
      this.downQueueBytes -= chunk.byteLength;
      await this.downWriter.write(chunk);
    }
  }

  async closeSession(reason = 'unspecified') {
    if (this.closed) return;
    this.closed = true;
    console.log('[vless-session] session_closed', { reason, mode: this.protocolMode });
    try { await this.socketWriter?.close(); } catch {}
    try { this.socket?.close(); } catch {}
    try { await this.downWriter?.close(); } catch {}
    this.pending.clear();
    this.downQueue = [];
    this.downQueueBytes = 0;
  }
}

function shortSessionId(value) {
  return String(value || '').slice(0, 8);
}

function errorMessage(error) {
  if (error instanceof Error) return error.message;
  return String(error);
}

function parseVless(bytes, expectedUuid) {
  if (bytes.byteLength < 24) return { error: 'short-header' };
  const expected = String(expectedUuid).replaceAll('-', '').toLowerCase();
  let actual = '';
  for (let i = 1; i <= 16; i++) actual += bytes[i].toString(16).padStart(2, '0');
  if (actual !== expected) return { error: 'uuid-mismatch' };
  let offset = 18 + bytes[17];
  if (offset + 4 > bytes.byteLength) return { error: 'short-command' };
  const command = bytes[offset++];
  const port = (bytes[offset] << 8) | bytes[offset + 1];
  offset += 2;
  const addressType = bytes[offset++];
  let address;
  if (addressType === 1) {
    if (offset + 4 > bytes.byteLength) return { error: 'short-ipv4' };
    address = `${bytes[offset]}.${bytes[offset + 1]}.${bytes[offset + 2]}.${bytes[offset + 3]}`;
    offset += 4;
  } else if (addressType === 2) {
    if (offset >= bytes.byteLength) return { error: 'short-domain-length' };
    const length = bytes[offset++];
    if (offset + length > bytes.byteLength) return { error: 'short-domain' };
    address = new TextDecoder().decode(bytes.subarray(offset, offset + length));
    offset += length;
  } else if (addressType === 3) {
    if (offset + 16 > bytes.byteLength) return { error: 'short-ipv6' };
    const view = new DataView(bytes.buffer, bytes.byteOffset + offset, 16);
    const parts = [];
    for (let i = 0; i < 8; i++) parts.push(view.getUint16(i * 2).toString(16));
    address = parts.join(':');
    offset += 16;
  } else {
    return { error: 'unknown-address-type' };
  }
  return { version: bytes[0], command, port, address, dataOffset: offset };
}

function concat(a, b) {
  const out = new Uint8Array(a.byteLength + b.byteLength);
  out.set(a);
  out.set(b, a.byteLength);
  return out;
}

function xhttpHeaders(contentType) {
  const headers = new Headers({
    'cache-control': 'no-store',
    'x-accel-buffering': 'no',
    'x-padding': randomPadding(128),
  });
  if (contentType) headers.set('content-type', contentType);
  headers.set('access-control-allow-origin', '*');
  headers.set('access-control-allow-methods', 'GET, POST, OPTIONS');
  headers.set('access-control-allow-headers', '*');
  return headers;
}

function randomPadding(length) {
  const alphabet = 'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789';
  const bytes = crypto.getRandomValues(new Uint8Array(length));
  let value = '';
  for (const byte of bytes) value += alphabet[byte % alphabet.length];
  return value;
}
