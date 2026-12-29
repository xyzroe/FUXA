'use strict';

/**
 * Minimal raw-UDP BACnet/IP device simulator for tests (no dependencies).
 * Answers ReadProperty for DEVICE object-list (complete -> segmented ComplexACK,
 * or by array index) and OBJECT_NAME of any object. It behaves like a strict
 * device: a SegmentACK with the SERVER bit set, or an unexpected SegmentACK,
 * is answered with Abort reason 2 (INVALID_APDU_IN_THIS_STATE).
 *
 * ReadPropertyMultiple (PRESENT_VALUE as REAL, OBJECT_NAME) with:
 *   maxApdu (default 1476)            largest APDU accepted/sent; bigger requests get Abort 11
 *   segmentation (default true)       false: replies > maxApdu get Abort 4 (also ReadProperty)
 *   rpmMaxObjects (default 0 = any)   more objects in one RPM get Abort 9 (out of resources)
 *   rpmSupported (default true)       false: RPM gets Reject 9 (unrecognized service)
 *   errorObjects: [instance, ...]     per-object error unknown-object in RPM / ReadProperty
 *   onRequest(info) -> undefined | 'drop' | 'malformed' (undecodable ACK) | {delay: ms}
 *   iAm: 'unicast' (default) | 'off' | 'broadcast' (sent to iAmBroadcastAddress)
 * WriteProperty (PRESENT_VALUE) is stored per object and read back by ReadProperty / RPM:
 *   writes: [{ objType, instance, prop, tag, value, priority }]   every accepted or refused request
 *   writeErrors: { instance: [errorClass, errorCode] }            answer the write with this BACnet Error
 *   strictTypes (default true)  wrong application tag -> Error property/invalid-data-type (2/9)
 *   NULL relinquishes the slot: the value returns to relinquishDefault (default 0)
 * stats.maxRequestApdu / stats.maxResponseApdu record the largest APDUs seen.
 */

const dgram = require('node:dgram');

const PROP_OBJECT_LIST = 76;
const PROP_OBJECT_NAME = 77;
const PROP_PRESENT_VALUE = 85;
const SVC_READ_PROPERTY = 0x0C;
const SVC_READ_PROPERTY_MULTIPLE = 0x0E;
const SVC_WRITE_PROPERTY = 0x0F;
// application tag expected for PRESENT_VALUE: 4 REAL, 9 ENUMERATED, 2 UNSIGNED
function pvTag(objType) { return [0, 1, 2].includes(objType) ? 4 : [3, 4, 5].includes(objType) ? 9 : [13, 14, 19].includes(objType) ? 2 : -1; }
function encAppUnsigned(tagNo, v) {
    const bytes = []; do { bytes.unshift(v & 0xFF); v = Math.floor(v / 256); } while (v > 0);
    return Buffer.from([(tagNo << 4) | bytes.length, ...bytes]);
}

function encReal(v) { const b = Buffer.alloc(5); b[0] = 0x44; b.writeFloatBE(v, 1); return b; }

/** Decode ReadAccessSpecifications; returns [{objType, instance, props:[{prop, arrayIndex}]}] or null. */
function decodeRpm(buf, off) {
    const specs = [];
    const readUint = (o, n) => { let v = 0; for (let i = 0; i < n; i++) v = v * 256 + buf[o + i]; return v; };
    while (off < buf.length) {
        if (buf[off] !== 0x0C || off + 6 > buf.length) return null;
        const raw = buf.readUInt32BE(off + 1); off += 5;
        if (buf[off] !== 0x1E) return null; off++;
        const spec = { objType: raw >>> 22, instance: raw & 0x3FFFFF, props: [] };
        while (off < buf.length && buf[off] !== 0x1F) {
            if ((buf[off] & 0xF8) !== 0x08) return null;
            const n = buf[off] & 0x07; const prop = readUint(off + 1, n); off += 1 + n;
            let arrayIndex;
            if (off < buf.length && (buf[off] & 0xF8) === 0x18 && (buf[off] & 0x07) < 5) { const m = buf[off] & 0x07; arrayIndex = readUint(off + 1, m); off += 1 + m; }
            spec.props.push({ prop, arrayIndex });
        }
        if (buf[off] !== 0x1F) return null; off++;
        specs.push(spec);
    }
    return specs;
}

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
        this.maxApdu = o.maxApdu || 1476;
        this.segmentation = o.segmentation !== false;
        this.rpmMaxObjects = o.rpmMaxObjects || 0;
        this.rpmSupported = o.rpmSupported !== false;
        this.errorObjects = new Set(o.errorObjects || []);
        this.onRequest = o.onRequest || null;
        this.iAm = o.iAm || 'unicast';
        this.iAmBroadcastAddress = o.iAmBroadcastAddress || '127.255.255.255';
        this.objects = [{ type: 8, instance: this.deviceId }];
        for (let i = 0; i < this.objectCount - 1; i++) this.objects.push({ type: 0, instance: 2001 + i });
        this.tx = new Map();
        this.stats = { aborts: [], segmentAcks: [], serverBitAcks: 0, requests: 0, maxInFlight: 0,
            rpmRequests: 0, rpmObjects: [], readProperty: 0, rejects: 0, dropped: 0, maxRequestApdu: 0, maxResponseApdu: 0 };
        this.inFlight = 0;
        this.writes = [];
        this.writeErrors = o.writeErrors || {};
        this.strictTypes = o.strictTypes !== false;
        this.relinquishDefault = o.relinquishDefault || 0;
        this.values = new Map();
    }

    _encPv(objType, instance) {
        const key = `${objType}-${instance}`;
        if (!this.values.has(key)) return encReal(instance + 0.5);
        const v = this.values.get(key), t = pvTag(objType);
        if (t === 9) return encAppUnsigned(9, v);
        if (t === 2) return encAppUnsigned(2, v);
        return encReal(v);
    }

    _onWrite(apdu, r) {
        const invokeId = apdu[2];
        let off = 4;
        if (apdu[off] !== 0x0C) return this._reject(invokeId, 4, r);
        const oid = apdu.readUInt32BE(off + 1); off += 5;
        const objType = oid >>> 22, instance = oid & 0x3FFFFF;
        const plen = apdu[off] & 0x07; let prop = 0;
        for (let i = 1; i <= plen; i++) prop = prop * 256 + apdu[off + i];
        off += 1 + plen;
        if ((apdu[off] & 0xF8) === 0x28) off += 1 + (apdu[off] & 0x07);   // array index
        if (apdu[off] !== 0x3E) return this._reject(invokeId, 4, r);
        off++;
        const b = apdu[off], tag = b >> 4, len = b & 0x07;
        let value = null;
        if (tag === 4) value = apdu.readFloatBE(off + 1);
        else if (tag === 2 || tag === 9) { value = 0; for (let i = 1; i <= len; i++) value = value * 256 + apdu[off + i]; }
        off += 1 + (tag === 0 ? 0 : len);
        if (apdu[off] === 0x3F) off++;
        let priority = null;
        if ((apdu[off] & 0xF8) === 0x48) priority = apdu[off + 1];
        const w = { objType, instance, prop, tag, value, priority };
        this.writes.push(w);
        const err = this.writeErrors[instance];
        if (err) return this._send(Buffer.from([0x50, invokeId, SVC_WRITE_PROPERTY, 0x91, err[0], 0x91, err[1]]), r);
        if (prop !== PROP_PRESENT_VALUE) return this._send(Buffer.from([0x50, invokeId, SVC_WRITE_PROPERTY, 0x91, 2, 0x91, 40]), r);
        if (this.strictTypes && tag !== 0 && tag !== pvTag(objType)) {
            return this._send(Buffer.from([0x50, invokeId, SVC_WRITE_PROPERTY, 0x91, 2, 0x91, 9]), r); // invalid-data-type
        }
        this.values.set(`${objType}-${instance}`, tag === 0 ? this.relinquishDefault : value);
        this._send(Buffer.from([0x20, invokeId, SVC_WRITE_PROPERTY]), r);   // SimpleACK
    }

    start(port) {
        return new Promise((resolve) => {
            this.sock = dgram.createSocket('udp4');
            this.sock.on('message', (m, r) => { try { this._onMessage(m, r); } catch (e) { /* malformed input */ } });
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
        if ((apdu[0] & 0xF0) !== 0x40) this.stats.maxResponseApdu = Math.max(this.stats.maxResponseApdu, apdu.length);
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
            if (this.iAm === 'off') return;
            const iam = Buffer.concat([Buffer.from([0x10, 0x00, 0xC4]), encObjectId(8, this.deviceId),
                encUnsigned(0x20, this.maxApdu), Buffer.from([0x91, this.segmentation ? 0x00 : 0x03]), encUnsigned(0x20, 260)]);
            if (this.iAm === 'broadcast') {
                this.sock.setBroadcast(true);
                return this._send(iam, { address: this.iAmBroadcastAddress, port: r.port });
            }
            return this._send(iam, r);
        }
    }

    _onConfirmed(apdu, r) {
        const invokeId = apdu[2], service = apdu[3];
        this.stats.maxRequestApdu = Math.max(this.stats.maxRequestApdu, apdu.length);
        if (this.onRequest) {
            const action = this.onRequest({ service, invokeId, apdu, sim: this });
            if (action === 'drop') { this.stats.dropped++; return; }
            if (action === 'malformed') return this._send(Buffer.from([0x30, invokeId, service, 0x1E, 0x1F]), r);
            if (action && action.delay) {
                const copy = Buffer.from(apdu);
                return setTimeout(() => { if (this.sock) this._handleConfirmed(copy, r); }, action.delay);
            }
        }
        return this._handleConfirmed(apdu, r);
    }

    _reject(invokeId, reason, r) {
        this.stats.rejects++;
        this._send(Buffer.from([0x60, invokeId, reason]), r);
    }

    _onRpm(apdu, r) {
        const invokeId = apdu[2];
        if (!this.rpmSupported) return this._reject(invokeId, 9 /* UNRECOGNIZED_SERVICE */, r);
        if (apdu.length > this.maxApdu) return this._abort(invokeId, 11 /* APDU_TOO_LONG */, r);
        const specs = decodeRpm(apdu, 4);
        if (!specs) return this._reject(invokeId, 4 /* INVALID_TAG */, r);
        this.stats.rpmRequests++;
        this.stats.rpmObjects.push(specs.length);
        if (this.rpmMaxObjects && specs.length > this.rpmMaxObjects) return this._abort(invokeId, 9 /* OUT_OF_RESOURCES */, r);
        const parts = [];
        for (const sp of specs) {
            parts.push(Buffer.from([0x0C]), encObjectId(sp.objType, sp.instance), Buffer.from([0x1E]));
            for (const p of sp.props) {
                parts.push(encUnsigned(0x28, p.prop));
                if (p.arrayIndex !== undefined) parts.push(encUnsigned(0x38, p.arrayIndex));
                const known = !this.errorObjects.has(sp.instance);
                let val = null;
                if (known && p.prop === PROP_PRESENT_VALUE) val = this._encPv(sp.objType, sp.instance);
                else if (known && p.prop === PROP_OBJECT_NAME) val = encCharString(`AI_${sp.objType}_${sp.instance}`);
                if (val) parts.push(Buffer.from([0x4E]), val, Buffer.from([0x4F]));
                else parts.push(Buffer.from([0x5E, 0x91, known ? 2 : 1, 0x91, known ? 32 : 31, 0x5F]));
            }
            parts.push(Buffer.from([0x1F]));
        }
        const body = Buffer.concat(parts);
        if (body.length + 3 > this.maxApdu) {
            const segAccepted = (apdu[0] & 0x02) !== 0;
            return this._abort(invokeId, (this.segmentation && segAccepted) ? 1 /* BUFFER_OVERFLOW */ : 4, r);
        }
        this._send(Buffer.concat([Buffer.from([0x30, invokeId, SVC_READ_PROPERTY_MULTIPLE]), body]), r);
    }

    _handleConfirmed(apdu, r) {
        const invokeId = apdu[2], service = apdu[3];
        if (service === SVC_READ_PROPERTY_MULTIPLE) return this._onRpm(apdu, r);
        if (service === SVC_WRITE_PROPERTY) return this._onWrite(apdu, r);
        if (service !== SVC_READ_PROPERTY) return this._reject(invokeId, 9, r);
        this.stats.readProperty++;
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
        } else if (this.errorObjects.has(rp.instance)) {
            done();
            return this._send(Buffer.from([0x50, invokeId, 0x0C, 0x91, 1, 0x91, 31]), r); // object/unknown-object
        } else if (rp.prop === PROP_PRESENT_VALUE) {
            values = this._encPv(rp.objType, rp.instance);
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
        if (!segAccepted || !this.segmentation) { done(); return this._abort(invokeId, 4, r); }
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
