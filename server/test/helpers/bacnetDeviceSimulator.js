'use strict';

/**
 * Minimal raw-UDP BACnet/IP device simulator for tests (no dependencies).
 * Answers ReadProperty for DEVICE object-list (complete -> segmented ComplexACK,
 * or by array index) and OBJECT_NAME of any object. It behaves like a strict
 * device: a SegmentACK with the SERVER bit set, or an unexpected SegmentACK,
 * is answered with Abort reason 2 (INVALID_APDU_IN_THIS_STATE).
 */

const dgram = require('node:dgram');

const PROP_OBJECT_LIST = 76;
const PROP_OBJECT_NAME = 77;

function encObjectId(type, instance) {
    const v = ((type & 0x3FF) << 22) | (instance & 0x3FFFFF);
    const b = Buffer.alloc(4); b.writeUInt32BE(v >>> 0); return b;
}
function encUnsigned(tagByteBase, value) {
    if (value < 0x100) return Buffer.from([tagByteBase | 1, value]);
    if (value < 0x10000) { const b = Buffer.alloc(3); b[0] = tagByteBase | 2; b.writeUInt16BE(value, 1); return b; }
    const b = Buffer.alloc(5); b[0] = tagByteBase | 4; b.writeUInt32BE(value, 1); return b;
}
function encCharString(str) {
    const data = Buffer.concat([Buffer.from([0]), Buffer.from(str, 'utf8')]);
    if (data.length < 5) return Buffer.concat([Buffer.from([0x70 | data.length]), data]);
    return Buffer.concat([Buffer.from([0x75, data.length]), data]);
}

function decodeReadProperty(buf, off) {
    // context 0 object id
    if (buf[off] !== 0x0C) return null;
    const raw = buf.readUInt32BE(off + 1); off += 5;
    const objType = raw >>> 22, instance = raw & 0x3FFFFF;
    const plen = buf[off] & 0x07; let prop = 0;
    for (let i = 0; i < plen; i++) prop = (prop << 8) | buf[off + 1 + i];
    off += 1 + plen;
    let arrayIndex;
    if (off < buf.length && (buf[off] & 0xF8) === 0x28) {
        const alen = buf[off] & 0x07; arrayIndex = 0;
        for (let i = 0; i < alen; i++) arrayIndex = arrayIndex * 256 + buf[off + 1 + i];
    }
    return { objType, instance, prop, arrayIndex };
}

class BacnetDeviceSimulator {
    constructor(opts) {
        const o = opts || {};
        this.deviceId = o.deviceId || 1234;
        this.objectCount = o.objectCount || 300;
        this.segmentSize = o.segmentSize || 400;      // payload bytes per segment
        this.window = o.window || 2;                  // proposed window size
        this.ackTimeoutMs = o.ackTimeoutMs || 800;
        this.maxConcurrent = o.maxConcurrent || 0;    // 0 = unlimited
        this.objects = [{ type: 8, instance: this.deviceId }];
        for (let i = 0; i < this.objectCount - 1; i++) this.objects.push({ type: 0, instance: 2001 + i });
        this.tx = new Map();
        this.stats = { aborts: [], segmentAcks: [], serverBitAcks: 0, requests: 0, maxInFlight: 0 };
        this.inFlight = 0;
    }

    start(port) {
        return new Promise((resolve) => {
            this.sock = dgram.createSocket('udp4');
            this.sock.on('message', (m, r) => this._onMessage(m, r));
            this.sock.bind(port || 0, '127.0.0.1', () => { this.port = this.sock.address().port; resolve(this.port); });
        });
    }

    stop() {
        for (const t of this.tx.values()) clearTimeout(t.timer);
        this.tx.clear();
        return new Promise(r => this.sock ? this.sock.close(() => r()) : r());
    }

    _send(apdu, r) {
        const npdu = Buffer.from([0x01, 0x00]);
        const len = 4 + npdu.length + apdu.length;
        const bvlc = Buffer.from([0x81, 0x0A, len >> 8, len & 0xFF]);
        this.sock.send(Buffer.concat([bvlc, npdu, apdu]), r.port, r.address);
    }

    _abort(invokeId, reason, r) {
        this.stats.aborts.push({ invokeId, reason });
        this._send(Buffer.from([0x71, invokeId, reason]), r);
    }

    _onMessage(msg, r) {
        if (msg.length < 6 || msg[0] !== 0x81) return;
        let off = 4;
        if (msg[off] !== 0x01) return;
        const ctrl = msg[off + 1]; off += 2;
        if (ctrl & 0x80) return; // network message
        if (ctrl & 0x20) { off += 3 + msg[off + 2]; off += 1; } // DNET (+hop count)
        if (ctrl & 0x08) { off += 3 + msg[off + 2]; }
        const apdu = msg.slice(off);
        const pdu = apdu[0] & 0xF0;
        if (pdu === 0x00) return this._onConfirmed(apdu, r);
        if (pdu === 0x40) return this._onSegmentAck(apdu, r);
        if (pdu === 0x10 && apdu[1] === 0x08) { // Who-Is -> I-Am (broadcast replies are sent unicast here)
            return this._send(Buffer.concat([Buffer.from([0x10, 0x00, 0xC4]), encObjectId(8, this.deviceId),
                encUnsigned(0x20, 1476), Buffer.from([0x91, 0x00]), encUnsigned(0x20, 260)]), r);
        }
    }

    _onConfirmed(apdu, r) {
        const invokeId = apdu[2], service = apdu[3];
        if (service !== 0x0C) return this._send(Buffer.from([0x60, invokeId, service]), r); // reject
        this.stats.requests++;
        this.inFlight++;
        this.stats.maxInFlight = Math.max(this.stats.maxInFlight, this.inFlight);
        const done = () => { this.inFlight--; };
        if (this.maxConcurrent && this.inFlight > this.maxConcurrent) {
            done();
            return this._abort(invokeId, 9 /* OUT_OF_RESOURCES */, r);
        }
        const rp = decodeReadProperty(apdu, 4);
        const head = Buffer.concat([Buffer.from([0x0C]), encObjectId(rp.objType, rp.instance), encUnsigned(0x18, rp.prop),
            rp.arrayIndex !== undefined ? encUnsigned(0x28, rp.arrayIndex) : Buffer.alloc(0)]);
        let values;
        if (rp.prop === PROP_OBJECT_LIST && rp.objType === 8) {
            if (rp.arrayIndex === 0) values = encUnsigned(0x20, this.objects.length);
            else if (rp.arrayIndex !== undefined) {
                const o = this.objects[rp.arrayIndex - 1];
                values = Buffer.concat([Buffer.from([0xC4]), encObjectId(o.type, o.instance)]);
            } else {
                values = Buffer.concat(this.objects.map(o => Buffer.concat([Buffer.from([0xC4]), encObjectId(o.type, o.instance)])));
            }
        } else if (rp.prop === PROP_OBJECT_NAME) {
            values = encCharString(`AI_${rp.objType}_${rp.instance}`);
        } else {
            done();
            return this._send(Buffer.from([0x50, invokeId, 0x0C, 0x91, 2, 0x91, 32]), r); // error property/unknown
        }
        const body = Buffer.concat([head, Buffer.from([0x3E]), values, Buffer.from([0x3F])]);
        const segAccepted = (apdu[0] & 0x02) !== 0;
        if (body.length <= this.segmentSize) {
            done();
            return this._send(Buffer.concat([Buffer.from([0x30, invokeId, 0x0C]), body]), r);
        }
        if (!segAccepted) { done(); return this._abort(invokeId, 4, r); }
        const chunks = [];
        for (let i = 0; i < body.length; i += this.segmentSize) chunks.push(body.slice(i, i + this.segmentSize));
        const key = `${r.address}:${r.port}#${invokeId}`;
        const t = { invokeId, chunks, next: 0, window: this.window, r, timer: null, done, firstAcked: false };
        this.tx.set(key, t);
        this._sendSegment(key, t, 0);   // first segment alone, wait for its ack (clause 5.4.4.2)
    }

    _sendSegment(key, t, seq) {
        const more = seq < t.chunks.length - 1;
        this._send(Buffer.concat([Buffer.from([0x38 | (more ? 0x04 : 0), t.invokeId, seq & 0xFF, this.window, 0x0C]), t.chunks[seq]]), t.r);
        t.next = seq + 1;
        clearTimeout(t.timer);
        t.timer = setTimeout(() => {   // no ack: a real device eventually aborts the transaction
            this.tx.delete(key); t.done();
            this._abort(t.invokeId, 2, t.r);
        }, this.ackTimeoutMs);
    }

    _sendWindow(key, t, from) {
        const last = Math.min(t.chunks.length - 1, from + t.window - 1);
        for (let s = from; s <= last; s++) this._sendSegment(key, t, s);
    }

    _onSegmentAck(apdu, r) {
        const flags = apdu[0] & 0x0F, invokeId = apdu[1], seq = apdu[2], win = apdu[3];
        this.stats.segmentAcks.push({ flags, invokeId, seq, win });
        const key = `${r.address}:${r.port}#${invokeId}`;
        const t = this.tx.get(key);
        if (flags & 0x01) {   // SERVER bit from a client: invalid in this state
            this.stats.serverBitAcks++;
            if (t) { clearTimeout(t.timer); this.tx.delete(key); t.done(); }
            return this._abort(invokeId, 2, r);
        }
        if (!t) return this._abort(invokeId, 2, r);
        clearTimeout(t.timer);
        t.window = Math.max(1, Math.min(win || 1, this.window));
        const from = (flags & 0x02) ? seq + 1 : seq + 1;
        if (from >= t.chunks.length) { this.tx.delete(key); t.done(); return; }
        this._sendWindow(key, t, from);
    }
}

module.exports = { BacnetDeviceSimulator };
