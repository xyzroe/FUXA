/**
 * BACnet segmented-response handling for node-bacnet clients.
 *
 * node-bacnet 0.2.x reassembles segmented ComplexACKs incorrectly:
 *  - the SegmentACK is sent to `msg.header.address`, which does not exist (the
 *    sender is in `msg.header.sender`), so it goes out as a BROADCAST;
 *  - the SegmentACK has the SERVER bit set although we are the client
 *    (ASHRAE 135 clause 20.1.6: SRV=0 when sent by the requesting BACnet user);
 *    devices answer with Abort INVALID_APDU_IN_THIS_STATE (reason 2);
 *  - reassembly state is global per client instead of per (peer, invokeId),
 *    and sequence numbers do not wrap at 256;
 *  - the reassembled PDU keeps the SEGMENTED bit in header.apduType.
 *
 * patchSegmentation() replaces the client's segment handler for ComplexACKs
 * with a per-transaction implementation of the requester side of clause 5.4.
 * It only patches when the expected private hooks exist (feature detection),
 * so a mocked or future client is left untouched.
 */

'use strict';

const { setStallTimeout, clearStallTimeout } = require('./stall-timer');

const PDU_TYPE_MASK = 0xF0;
const PDU_COMPLEX_ACK = 0x30;
const PDU_SEGMENT_ACK = 0x40;
const MORE_FOLLOWS = 0x04;
const SEGMENTED_MESSAGE = 0x08;

function _peerKey(receiver) {
    if (!receiver) return '?';
    if (typeof receiver === 'string') return receiver;
    return `${receiver.forwardedFrom || ''}|${receiver.address || ''}`;
}

function patchSegmentation(client, options) {
    if (!client || client.__fuxaSegmentationPatched) {
        return false;
    }
    if (typeof client._processSegment !== 'function' ||
        typeof client._segmentAckResponse !== 'function' ||
        typeof client._handlePdu !== 'function') {
        return false;
    }
    const opts = options || {};
    const timeoutMs = opts.timeout > 0 ? opts.timeout : 10000;
    const original = client._processSegment;
    const store = new Map();

    const drop = (key) => {
        const st = store.get(key);
        if (st) clearStallTimeout(st.timer);
        store.delete(key);
    };
    const touch = (key, st) => {
        clearStallTimeout(st.timer);
        st.timer = setStallTimeout(() => store.delete(key), timeoutMs).unref();
    };

    client._processSegment = function (msg, server, buffer, offset, length) {
        const type = msg ? msg.type : 0;
        const pdu = type & PDU_TYPE_MASK;
        if (pdu === PDU_SEGMENT_ACK) {
            // We never send segmented requests; node-bacnet 0.2.x would treat
            // the SegmentACK as a data segment. Ignore it.
            return;
        }
        if (pdu !== PDU_COMPLEX_ACK) {
            // Segmented confirmed requests (we act as server): keep library behaviour.
            return original.apply(this, arguments);
        }
        const header = msg.header || {};
        const receiver = header.sender || header.address;
        const key = `${_peerKey(receiver)}#${msg.invokeId}`;
        const seq = msg.sequencenumber & 0xFF;
        const more = (type & MORE_FOLLOWS) !== 0;
        const payload = Buffer.from(buffer.slice(offset, offset + length));
        let st = store.get(key);
        const ack = (negative, sequence) => {
            try {
                this._segmentAckResponse(receiver, negative, false, msg.invokeId, sequence, st.window);
            } catch (err) {
                // never let a send failure break the receive loop
            }
        };

        if (!st) {
            if (seq !== 0) {
                // segment of an unknown/expired transaction: drop, the request will time out
                return;
            }
            st = {
                segments: [payload],
                last: 0,
                initial: 0,
                window: Math.max(1, Math.min(127, msg.proposedWindowNumber || 1)),
                type: type & ~(SEGMENTED_MESSAGE | MORE_FOLLOWS),
                service: msg.service,
                timer: null
            };
            store.set(key, st);
            touch(key, st);
            if (more) {
                ack(false, 0);
                return;
            }
        } else {
            const expected = (st.last + 1) & 0xFF;
            if (seq !== expected) {
                // duplicate or gap: ask the server to resend after the last good segment
                touch(key, st);
                ack(true, st.last);
                return;
            }
            st.last = seq;
            st.segments.push(payload);
            touch(key, st);
            if (more) {
                if (((seq - st.initial) & 0xFF) >= st.window) {
                    st.initial = seq;
                    ack(false, seq);
                }
                return;
            }
        }
        // final segment
        ack(false, seq);
        drop(key);
        const apdu = Buffer.concat([Buffer.from([st.type, msg.invokeId & 0xFF, st.service & 0xFF]), ...st.segments]);
        const newHeader = Object.assign({}, header, { apduType: st.type });
        this._handlePdu(apdu, 0, apdu.length, newHeader);
    };
    client._fuxaSegmentStore = store;
    client.__fuxaSegmentationPatched = true;
    return true;
}

/**
 * Small keyed concurrency limiter: at most `limit` tasks in flight per key.
 */
function createKeyedLimiter(limit) {
    const max = Math.max(1, limit || 1);
    const queues = new Map();
    const next = (key) => {
        const q = queues.get(key);
        if (!q) return;
        while (q.active < max && q.waiting.length) {
            const job = q.waiting.shift();
            q.active++;
            Promise.resolve().then(job.fn).then(job.resolve, job.reject).finally(() => {
                q.active--;
                if (!q.active && !q.waiting.length) queues.delete(key);
                else next(key);
            });
        }
    };
    return function run(key, fn) {
        return new Promise((resolve, reject) => {
            let q = queues.get(key);
            if (!q) { q = { active: 0, waiting: [] }; queues.set(key, q); }
            q.waiting.push({ fn, resolve, reject });
            next(key);
        });
    };
}

function isSegmentationUnsupported(err) {
    const text = String(err && (err.message || err));
    return /segmentation/i.test(text) || /BacnetAbort - Reason:4\b/.test(text);
}

function isRetryable(err) {
    if (!err) return false;
    if (isSegmentationUnsupported(err)) return false;
    const text = String(err.message || err);
    return /Abort|timeout|ERR_TIMEOUT/i.test(text);
}

async function withRetry(fn, attempts, baseDelayMs, shouldRetry) {
    const tries = Math.max(1, attempts || 1);
    const check = shouldRetry || isRetryable;
    let lastErr;
    for (let i = 0; i < tries; i++) {
        try {
            return await fn();
        } catch (err) {
            lastErr = err;
            if (i === tries - 1 || !check(err)) break;
            await new Promise(r => setTimeout(r, (baseDelayMs || 0) * Math.pow(2, i)));
        }
    }
    throw lastErr;
}

module.exports = { patchSegmentation, createKeyedLimiter, withRetry, isRetryable, isSegmentationUnsupported };
