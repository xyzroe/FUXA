/**
 * Shared BACnet/IP UDP transport.
 *
 * node-bacnet creates one UDP socket per client. Several FUXA BACnet devices on the same
 * interface:port then fight over the port (EADDRINUSE, or with reuseAddr the kernel hands each
 * reply to a random socket). This hub owns ONE socket per interface:port for the whole process
 * and gives every client a virtual transport (node-bacnet `transport` option).
 *
 * Routing rules:
 *  - outgoing confirmed requests register (peer, invokeId) -> owner;
 *  - incoming SimpleACK / ComplexACK / SegmentACK / Error / Reject / Abort go to the owner only,
 *    unmatched ones are counted and dropped (wrong peer, expired, unknown id);
 *  - incoming unconfirmed requests (I-Am, COV notifications ...) go to every client;
 *  - invoke ids are allocated by the hub so clients never share an id.
 */
'use strict';

const dgram = require('dgram');
const EventEmitter = require('events');
const { setStallTimeout, clearStallTimeout } = require('./stall-timer');

const DEFAULT_PORT = 47808;
const MAX_PAYLOAD = 1482;
const WILDCARD = '0.0.0.0';
const DEFAULT_TTL_MS = 10000;       // pending confirmed request without any answer
const SEGMENT_LINGER_MS = 2000;     // keep owner after the final segment (duplicate re-ack)
const RESERVE_TTL_MS = 5000;        // id allocated but not sent yet
const MAX_UNSENT = 64;              // frames kept while the socket is binding

const PDU = { CONFIRMED: 0, UNCONFIRMED: 1, SIMPLE_ACK: 2, COMPLEX_ACK: 3, SEGMENT_ACK: 4, ERROR: 5, REJECT: 6, ABORT: 7 };

const hubs = new Map();

function normalizePeer(receiver) {
    let a = receiver;
    if (a && typeof a === 'object') a = a.address;
    if (typeof a !== 'string' || !a) return '';
    return a.replace(/:47808$/, '');
}

/**
 * Locate the APDU inside a BACnet/IP frame. Returns the offset or -1 (network layer
 * message, unknown BVLC function, or truncated frame).
 */
function apduOffset(buf) {
    if (!Buffer.isBuffer(buf) || buf.length < 6 || buf[0] !== 0x81) return -1;
    let o;
    switch (buf[1]) {
        case 0x0a: case 0x0b: o = 4; break;   // original unicast / broadcast
        case 0x04: o = 10; break;             // forwarded NPDU (+6 bytes B/IP address)
        default: return -1;
    }
    if (buf.length < o + 2 || buf[o] !== 0x01) return -1;
    const ctrl = buf[o + 1];
    o += 2;
    if (ctrl & 0x80) return -1;               // network layer message, no APDU
    if (ctrl & 0x20) {                         // DNET(2) DLEN(1) DADR(DLEN)
        if (buf.length < o + 3) return -1;
        o += 3 + buf[o + 2];
    }
    if (ctrl & 0x08) {                         // SNET(2) SLEN(1) SADR(SLEN)
        if (buf.length < o + 3) return -1;
        o += 3 + buf[o + 2];
    }
    if (ctrl & 0x20) o += 1;                   // hop count
    return o < buf.length ? o : -1;
}

/** Original sender of a forwarded NPDU ("a.b.c.d" or "a.b.c.d:port"), else null. */
function forwardedFrom(buf) {
    if (!Buffer.isBuffer(buf) || buf.length < 10 || buf[0] !== 0x81 || buf[1] !== 0x04) return null;
    const port = buf.readUInt16BE(8);
    const ip = `${buf[4]}.${buf[5]}.${buf[6]}.${buf[7]}`;
    return port === DEFAULT_PORT ? ip : `${ip}:${port}`;
}

/** Decode the routing-relevant part of an APDU: { type, invokeId, segmented, moreFollows }. */
function inspect(buf) {
    const o = apduOffset(buf);
    if (o < 0) return null;
    const b0 = buf[o];
    const type = b0 >> 4;
    const r = { type, invokeId: -1, segmented: false, moreFollows: false };
    if (type === PDU.CONFIRMED) {
        if (buf.length < o + 3) return null;
        r.invokeId = buf[o + 2];
        r.segmented = !!(b0 & 0x08);
        r.moreFollows = !!(b0 & 0x04);
    } else if (type !== PDU.UNCONFIRMED) {
        if (buf.length < o + 2) return null;
        r.invokeId = buf[o + 1];
        if (type === PDU.COMPLEX_ACK) {
            r.segmented = !!(b0 & 0x08);
            r.moreFollows = !!(b0 & 0x04);
        }
    }
    return r;
}

class VirtualTransport extends EventEmitter {
    constructor(hub, broadcastAddress) {
        super();
        this._hub = hub;
        this._broadcast = broadcastAddress;
        this._opened = false;
        this._closed = false;
        this.client = null;
    }
    getBroadcastAddress() { return this._broadcast || this._hub.broadcastAddress; }
    getMaxPayload() { return MAX_PAYLOAD; }
    get ownAddress() { return this._hub.ownAddress; }
    open() {
        if (this._opened || this._closed) return;
        this._opened = true;
        this._hub._open(this);
    }
    send(buffer, offset, receiver) {
        if (this._closed) return;
        this._hub._send(this, buffer, offset, receiver || this.getBroadcastAddress(), !receiver);
    }
    close() {
        if (this._closed) return;
        this._closed = true;
        this._hub._release(this);
        setImmediate(() => this.emit('close'));
    }
}

class TransportHub {
    constructor(key, settings) {
        this.key = key;
        this.interface = settings.interface || WILDCARD;
        this.port = settings.port || DEFAULT_PORT;
        this.broadcastAddress = settings.broadcastAddress || '255.255.255.255';
        this.logger = settings.logger || null;
        this.members = new Set();      // acquired virtual transports (refcount)
        this.open = new Set();          // members that called open()
        this.pending = new Map();       // "peer#id" -> { owner, timer }
        this.reserved = new Map();      // id -> timer (allocated, not sent yet)
        this.unsent = [];               // frames sent while the socket is still binding
        this.nextId = 1;
        this.sock = null;
        this.listening = false;
        this.ownAddress = null;
        this.closed = null;             // promise of the previous socket close
        this.echo = new Map();          // our own broadcasts, to ignore their echo
        this.stats = { delivered: 0, broadcast: 0, unmatched: 0, malformed: 0, errors: 0 };
    }

    _log(level, msg) {
        const l = this.logger;
        if (l && typeof l[level] === 'function') l[level](msg);
        else if (l && typeof l.info === 'function') l.info(msg);
    }

    // ---- socket lifecycle ----
    _open(vt) {
        this.open.add(vt);
        if (this.listening) {
            setImmediate(() => { if (!vt._closed) vt.emit('listening', this.ownAddress); });
            return;
        }
        if (this.sock) return;          // binding in progress, 'listening' follows
        const wait = this.closed || Promise.resolve();
        this.sock = 'pending';
        wait.then(() => {
            if (!this.members.size) { this.sock = null; this.unsent = []; return; }
            this._bind(false);
        });
    }

    _bind(reuseAddr) {
        const sock = dgram.createSocket({ type: 'udp4', reuseAddr });
        this.sock = sock;
        sock.on('message', (m, rinfo) => this._onMessage(m, rinfo));
        sock.on('error', (err) => {
            if (!this.listening && err && err.code === 'EADDRINUSE' && !reuseAddr) {
                this._log('error', `bacnet: ${this.interface}:${this.port} is already in use by another process; ` +
                    'retrying with reuseAddr (replies may be lost while the other process holds the port)');
                try { sock.close(); } catch { /* ignore */ }
                if (this.sock === sock) this._bind(true);
                return;
            }
            this.stats.errors++;
            this._log('error', `bacnet: transport ${this.key} error: ${err && err.message}`);
            for (const vt of this.open) this._safe(() => vt.emit('error', err));
        });
        sock.on('listening', () => {
            if (this.sock !== sock) return;
            try { sock.setBroadcast(true); } catch { /* ignore */ }
            this.listening = true;
            this.ownAddress = sock.address();
            if (reuseAddr) this._log('warn', `bacnet: ${this.key} bound with reuseAddr`);
            const unsent = this.unsent;
            this.unsent = [];
            for (const f of unsent) if (!f.vt._closed) this._send(f.vt, f.buffer, f.buffer.length, f.receiver, f.isBroadcast);
            for (const vt of this.open) this._safe(() => vt.emit('listening', this.ownAddress));
        });
        sock.bind(this.port, this.interface === WILDCARD ? undefined : this.interface);
    }

    _shutdown() {
        const sock = this.sock;
        this.sock = null;
        this.listening = false;
        this.ownAddress = null;
        this.unsent = [];
        for (const p of this.pending.values()) clearStallTimeout(p.timer);
        this.pending.clear();
        for (const t of this.reserved.values()) clearTimeout(t);
        this.reserved.clear();
        for (const e of this.echo.values()) clearTimeout(e.timer);
        this.echo.clear();
        if (!sock || sock === 'pending') { this.closed = null; return; }
        this.closed = new Promise((resolve) => {
            sock.once('close', resolve);
            try { sock.close(); } catch { resolve(); }
        }).then(() => { this.closed = null; });
    }

    _release(vt) {
        if (!this.members.delete(vt)) return;
        this.open.delete(vt);
        for (const [k, p] of this.pending) {
            if (p.owner === vt) { clearStallTimeout(p.timer); this.pending.delete(k); }
        }
        if (!this.members.size) this._shutdown();
    }

    // ---- invoke ids ----
    _inUse(id) {
        if (this.reserved.has(id)) return true;
        for (const k of this.pending.keys()) if (k.endsWith('#' + id)) return true;
        return false;
    }

    allocateInvokeId() {
        for (let i = 0; i < 255; i++) {
            const id = this.nextId;
            this.nextId = id >= 255 ? 1 : id + 1;
            if (!this._inUse(id)) {
                const t = setTimeout(() => this.reserved.delete(id), RESERVE_TTL_MS);
                if (t.unref) t.unref();
                this.reserved.set(id, t);
                return id;
            }
        }
        this._log('warn', `bacnet: ${this.key} has no free invoke id, reusing`);
        const id = this.nextId;
        this.nextId = id >= 255 ? 1 : id + 1;
        return id;
    }

    _track(key, owner, ttl) {
        const old = this.pending.get(key);
        if (old) clearStallTimeout(old.timer);
        const timer = setStallTimeout(() => {
            const cur = this.pending.get(key);
            if (cur && cur.timer === timer) this.pending.delete(key);
        }, ttl).unref();
        this.pending.set(key, { owner, timer });
    }

    _ttlFor(vt) {
        const s = vt.client && vt.client._settings;
        const t = s && Number(s.apduTimeout);
        return t > 0 ? Math.max(DEFAULT_TTL_MS, t * 2 + 1000) : DEFAULT_TTL_MS;
    }

    // ---- data path ----
    _send(vt, buffer, offset, receiver, isBroadcast) {
        if (!this.listening) {
            // the client sends (Who-Is) right after open(), while the socket is still binding
            if (this.sock && this.unsent.length < MAX_UNSENT) {
                this.unsent.push({ vt, buffer: Buffer.from(buffer.subarray(0, offset)), receiver, isBroadcast });
            } else {
                this._log('warn', `bacnet: ${this.key} send before listening dropped`);
            }
            return;
        }
        const info = inspect(buffer.length > offset ? buffer.subarray(0, offset) : buffer);
        const peer = normalizePeer(receiver);
        if (info && info.type === PDU.CONFIRMED && peer && !isBroadcast) {
            const key = peer + '#' + info.invokeId;
            const cur = this.pending.get(key);
            if (cur && cur.owner !== vt) {
                this._log('warn', `bacnet: invoke id ${info.invokeId} to ${peer} already in use by another client`);
            }
            const r = this.reserved.get(info.invokeId);
            if (r) { clearTimeout(r); this.reserved.delete(info.invokeId); }
            this._track(key, vt, this._ttlFor(vt));
        }
        if (isBroadcast) {
            const copy = Buffer.from(buffer.subarray(0, offset));
            const id = Symbol('b');
            const timer = setTimeout(() => this.echo.delete(id), 10000);
            if (timer.unref) timer.unref();
            this.echo.set(id, { buf: copy, timer });
        }
        const addr = typeof receiver === 'object' && receiver ? receiver.address : receiver;
        const [host, port] = String(addr).split(':');
        try {
            this.sock.send(buffer, 0, offset, Number(port) || DEFAULT_PORT, host);
        } catch (err) {
            this._log('error', `bacnet: ${this.key} send to ${addr} failed: ${err.message}`);
        }
    }

    _safe(fn) {
        try { fn(); } catch (err) {
            this.stats.errors++;
            this._log('error', `bacnet: ${this.key} handler error: ${err && err.message}`);
        }
    }

    _onMessage(msg, rinfo) {
        try {
            if (this.ownAddress && rinfo.port === this.ownAddress.port) {
                for (const e of this.echo.values()) if (msg.equals(e.buf)) return;
            }
            const src = rinfo.address + (rinfo.port === DEFAULT_PORT ? '' : ':' + rinfo.port);
            const info = inspect(msg);
            if (!info) {
                // BVLC results, network layer messages, garbage: nothing a client could route by invoke id
                if (apduOffset(msg) < 0 && !(msg.length >= 2 && msg[0] === 0x81)) this.stats.malformed++;
                return;
            }
            if (info.type === PDU.UNCONFIRMED) {
                this.stats.broadcast++;
                for (const vt of this.open) this._safe(() => vt.emit('message', msg, src));
                return;
            }
            if (info.type === PDU.CONFIRMED) {
                // a device asking us something: one answer is enough
                const first = this.open.values().next().value;
                if (first) this._safe(() => first.emit('message', msg, src));
                return;
            }
            const peers = [normalizePeer(src)];
            const fwd = forwardedFrom(msg);
            if (fwd) peers.unshift(normalizePeer(fwd));
            let key = null, entry = null;
            for (const p of peers) {
                const k = p + '#' + info.invokeId;
                if (this.pending.has(k)) { key = k; entry = this.pending.get(k); break; }
            }
            if (!entry || entry.owner._closed) {
                this.stats.unmatched++;
                return;
            }
            const owner = entry.owner;
            if (info.type === PDU.COMPLEX_ACK && info.segmented) {
                this._track(key, owner, info.moreFollows ? this._ttlFor(owner) : SEGMENT_LINGER_MS);
            } else if (info.type === PDU.SEGMENT_ACK) {
                this._track(key, owner, this._ttlFor(owner));
            } else {
                clearStallTimeout(entry.timer);
                this.pending.delete(key);
            }
            this.stats.delivered++;
            this._safe(() => owner.emit('message', msg, src));
        } catch (err) {
            this.stats.malformed++;
            this._log('error', `bacnet: ${this.key} dropped bad packet from ${rinfo && rinfo.address}: ${err && err.message}`);
        }
    }
}

function _findHub(iface, port) {
    const exact = hubs.get(`${iface}:${port}`);
    if (exact) return exact;
    for (const h of hubs.values()) {
        if (h.port !== port) continue;
        if (iface === WILDCARD || h.interface === WILDCARD) return h;
    }
    return null;
}

/**
 * Get a virtual transport for interface:port. Pass it to `new Bacnet({ transport })`, then call
 * `attach(client, transport)`. The socket is opened by the client (transport.open()) and closed
 * when the last client closes.
 */
function acquire(settings) {
    const s = settings || {};
    const iface = s.interface || WILDCARD;
    const port = Number(s.port) || DEFAULT_PORT;
    let hub = _findHub(iface, port);
    if (hub && hub.interface !== iface && !hub.members.size) {
        // idle hub bound to another interface: start a new one after the old socket closed
        const prev = hub.closed;
        hubs.delete(hub.key);
        hub = new TransportHub(`${iface}:${port}`, { interface: iface, port, broadcastAddress: s.broadcastAddress, logger: s.logger });
        hub.closed = prev;
        hubs.set(hub.key, hub);
    }
    if (hub && hub.interface !== iface) {
        const l = s.logger || hub.logger;
        if (l && typeof l.info === 'function') l.info(`bacnet: ${iface}:${port} shares the socket bound to ${hub.key}`);
    }
    if (!hub) {
        const key = `${iface}:${port}`;
        hub = hubs.get(key);
        if (!hub) {
            hub = new TransportHub(key, { interface: iface, port, broadcastAddress: s.broadcastAddress, logger: s.logger });
            hubs.set(key, hub);
        }
    }
    if (s.logger && !hub.members.size) hub.logger = s.logger;
    const vt = new VirtualTransport(hub, s.broadcastAddress);
    hub.members.add(vt);
    return vt;
}

/** Bind a node-bacnet client to its virtual transport so the hub allocates its invoke ids. */
function attach(client, transport) {
    if (!(transport instanceof VirtualTransport)) return false;
    transport.client = client;
    if (client && typeof client._getInvokeId === 'function') {
        client._getInvokeId = () => transport._hub.allocateInvokeId();
    }
    return true;
}

/** Diagnostics: open sockets and counters. */
function getStats() {
    const out = {};
    for (const [k, h] of hubs) {
        out[k] = { clients: h.members.size, listening: h.listening, pending: h.pending.size, ...h.stats };
    }
    return out;
}

/** Number of hubs that currently own (or are opening) a socket. */
function openSocketCount() {
    let n = 0;
    for (const h of hubs.values()) if (h.sock) n++;
    return n;
}

/** Resolves when every socket closed after its last release (tests, shutdown). */
async function whenIdle() {
    await Promise.all([...hubs.values()].map(h => h.closed || null));
}

module.exports = { acquire, attach, getStats, openSocketCount, whenIdle, _internals: { apduOffset, inspect, normalizePeer, forwardedFrom, hubs } };
