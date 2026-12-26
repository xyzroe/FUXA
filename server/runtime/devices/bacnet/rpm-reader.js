'use strict';

/**
 * Batched ReadPropertyMultiple reader for BACnet/IP.
 *
 * - planBatches() splits the objects into batches that fit the device's max APDU in both
 *   directions (request and an unsegmented reply) and a per-request object cap.
 * - readAll() reads every batch, halves a batch on size related aborts, retries a timeout once,
 *   falls back to ReadProperty when the device does not support RPM, and keeps the values of
 *   every successful batch. Per-object errors are reported in `errors`.
 * - only protocol errors (abort/reject) change the state kept between cycles, never a timeout.
 *   The learned batch size grows again after clean cycles, and RPM support is checked again later.
 */

const { setStallTimeout, clearStallTimeout } = require('./stall-timer');

const MAX_BVLC_APDU = 1476;              // largest APDU BACnet/IP can carry
const REQ_HEADER = 4;                    // confirmed request header (unsegmented)
const RESP_HEADER = 3;                   // complex ACK header (unsegmented)
const DEFAULT_RESP_BYTES_PER_OBJECT = 16; // objectId 5 + open/close 2 + propId 2 + open/close 2 + REAL 5
const DEFAULT_MAX_OBJECTS = 50;
const DEFAULT_APDU_TIMEOUT = 3000;
const ERROR_TAG = 105;                   // node-bacnet ApplicationTag.ERROR
const PROP_PRESENT_VALUE = 85;
const GROW_AFTER_CYCLES = 30;            // clean cycles before a reduced batch size is doubled
const GROW_AFTER_CYCLES_MAX = 960;       // limit of the back-off when growing fails
const RPM_RECHECK_MS = 600000;           // a device without RPM is probed again after this time

const ABORT_BUFFER_OVERFLOW = 1;
const ABORT_SEGMENTATION_NOT_SUPPORTED = 4;
const ABORT_OUT_OF_RESOURCES = 9;        // also REJECT_UNRECOGNIZED_SERVICE (node-bacnet merges both)
const ABORT_APDU_TOO_LONG = 11;
const ERROR_CODE_UNRECOGNIZED_SERVICE = 140;  // not in all stacks; checked by name too

/** Encoded length of an unsigned in a context/application tag (tag byte + data). */
function _uintLen(v) {
    if (v < 0x100) return 2;
    if (v < 0x10000) return 3;
    if (v < 0x1000000) return 4;
    return 5;
}

/** Real encoded size of one ReadAccessSpecification for a single property. */
function requestBytesFor(obj, propertyId) {
    const prop = (obj && obj.propertyId !== undefined) ? obj.propertyId : propertyId;
    // [0] objectId (5) + [1] open (1) + propertyId + optional array index + [1] close (1)
    let len = 5 + 1 + _uintLen(prop) + 1;
    if (obj && obj.index !== undefined && obj.index !== null && obj.index !== 0xFFFFFFFF) len += _uintLen(obj.index);
    return len;
}

/** Number of objects one reply can carry without segmentation. */
function budget(maxApdu) {
    const apdu = Math.min(MAX_BVLC_APDU, Math.max(50, parseInt(maxApdu) || MAX_BVLC_APDU));
    return { apdu, request: apdu - REQ_HEADER, response: apdu - RESP_HEADER };
}

/**
 * Split objects into batches.
 * @param {Array<{type:number, instance:number}>} objects
 * @param {{maxApdu?:number, maxObjects?:number, propertyId?:number, responseBytesPerObject?:number}} opts
 * @returns {Array<Array>} batches
 */
function planBatches(objects, opts) {
    const o = opts || {};
    const b = budget(o.maxApdu);
    const propertyId = o.propertyId !== undefined ? o.propertyId : PROP_PRESENT_VALUE;
    const respPer = Math.max(1, o.responseBytesPerObject || DEFAULT_RESP_BYTES_PER_OBJECT);
    const maxObjects = Math.max(1, parseInt(o.maxObjects) || DEFAULT_MAX_OBJECTS);
    const batches = [];
    let cur = [], reqLen = 0, respLen = 0;
    for (const obj of objects || []) {
        const rq = requestBytesFor(obj, propertyId);
        const rs = respPer + (_uintLen(propertyId) - 2);
        if (cur.length && (cur.length >= maxObjects || reqLen + rq > b.request || respLen + rs > b.response)) {
            batches.push(cur); cur = []; reqLen = 0; respLen = 0;
        }
        cur.push(obj); reqLen += rq; respLen += rs;
    }
    if (cur.length) batches.push(cur);
    return batches;
}

function _reason(err) {
    if (!err) return undefined;
    if (err.bacnetAbortReason !== undefined) return err.bacnetAbortReason;
    const m = /Bacnet(?:Abort|Reject) - Reason:(\d+)/.exec(String(err.message || err));
    return m ? parseInt(m[1]) : undefined;
}

function isTimeout(err) {
    return !!err && /ERR_TIMEOUT|DEADLINE/.test(String(err.message || err));
}

function isSizeError(err) {
    const r = _reason(err);
    return r === ABORT_BUFFER_OVERFLOW || r === ABORT_SEGMENTATION_NOT_SUPPORTED || r === ABORT_APDU_TOO_LONG;
}

/** Reason 9 can mean "unrecognized service" (Reject) or "out of resources" (Abort). */
function isMaybeUnsupported(err) {
    if (!err) return false;
    if (_reason(err) === ABORT_OUT_OF_RESOURCES) return true;
    if (err.bacnetErrorCode === ERROR_CODE_UNRECOGNIZED_SERVICE) return true;
    return /UNRECOGNIZED_SERVICE|SERVICE_REQUEST_DENIED/i.test(String(err.message || err));
}

function _key(objectId) { return `${objectId.type}:${objectId.instance}`; }

function _withDeadline(promiseFactory, ms) {
    return new Promise((resolve, reject) => {
        let done = false;
        const t = setStallTimeout(() => { if (!done) { done = true; reject(new Error('DEADLINE exceeded')); } }, ms);
        let p;
        try { p = Promise.resolve(promiseFactory()); } catch (e) { p = Promise.reject(e); }
        p.then(v => { if (!done) { done = true; clearStallTimeout(t); resolve(v); } },
            e => { if (!done) { done = true; clearStallTimeout(t); reject(e || new Error('unknown error')); } });
    });
}

/** Parse an RPM ACK into values/errors for the requested batch. Throws on a malformed reply. */
function parseReply(reply, batch, propertyId) {
    if (!reply || !Array.isArray(reply.values)) throw new Error('INVALID_DECODING: malformed RPM reply');
    const want = new Map(batch.map(o => [_key(o), o]));
    const values = [], errors = [];
    for (const entry of reply.values) {
        if (!entry || !entry.objectId || !Array.isArray(entry.values)) continue;
        const k = _key(entry.objectId);
        const obj = want.get(k);
        if (!obj) continue;
        const prop = entry.values.find(p => p && (p.id === propertyId || p.property === propertyId)) || entry.values[0];
        const v = prop && prop.value;
        const first = Array.isArray(v) ? v[0] : v;
        if (!prop || v === undefined || (first && first.type === ERROR_TAG)) {
            const e = first && first.value ? first.value : {};
            errors.push({ objectId: obj, error: `errorClass: ${e.errorClass}, errorCode: ${e.errorCode}`, errorClass: e.errorClass, errorCode: e.errorCode });
        } else {
            values.push({ objectId: obj, value: v });
        }
        want.delete(k);
    }
    for (const obj of want.values()) errors.push({ objectId: obj, error: 'missing in reply' });
    return { values, errors };
}

/** A size error reduced the batch size: wait longer before growing if the last growth caused it. */
function _onSizeError(device) {
    const r = device.rpmRecovery;
    device.rpmRecovery = { clean: 0, wait: r && r.grown ? Math.min(r.wait * 2, GROW_AFTER_CYCLES_MAX) : (r ? r.wait : GROW_AFTER_CYCLES), grown: false };
}

/** After enough clean cycles double the learned batch size, up to the configured maximum. */
function _recoverBatchSize(device, clean) {
    const r = device.rpmRecovery;
    if (!r || !clean || ++r.clean < r.wait) return;
    r.clean = 0;
    if (!device.rpmBatchSize) { device.rpmRecovery = undefined; return; }
    r.grown = true;
    device.rpmBatchSize *= 2;
    if (device.rpmBatchSize >= (parseInt(device.maxObjects) || DEFAULT_MAX_OBJECTS)) device.rpmBatchSize = undefined;
}

/**
 * Read one property from many objects of one device.
 * @param {object} args
 * @param {Array<{type:number, instance:number}>} args.objects
 * @param {number} [args.propertyId=85]
 * @param {object} [args.device] persistent per-device state: {maxApdu, maxObjects, rpmBatchSize, rpmSupported}
 * @param {function(Array):Promise} args.request sends one RPM for a batch, resolves the node-bacnet reply
 * @param {function(object):Promise} [args.readOne] ReadProperty fallback, resolves the value array
 * @param {function(function():Promise):Promise} [args.limit] per-device limiter; the deadline of a request starts
 *   when the limiter runs it, so time spent in the queue is not counted
 * @param {number} [args.apduTimeout=3000] deadline = apduTimeout + 1000 per request
 * @param {number} [args.concurrency=2] batches in flight
 * @param {object} [args.logger]
 * @returns {Promise<{values:Array, errors:Array, stats:object}>}
 */
async function readAll(args) {
    const a = args || {};
    const propertyId = a.propertyId !== undefined ? a.propertyId : PROP_PRESENT_VALUE;
    const device = a.device || {};
    const deadlineMs = (a.apduTimeout || DEFAULT_APDU_TIMEOUT) + (a.deadlineSlackMs !== undefined ? a.deadlineSlackMs : 1000);
    const concurrency = Math.max(1, a.concurrency || 2);
    const logger = a.logger;
    const limit = a.limit || (fn => fn());
    const send = (fn) => limit(() => _withDeadline(fn, deadlineMs));
    const values = [], errors = [];
    const stats = { requests: 0, batches: 0, splits: 0, retries: 0, timeouts: 0, fallback: false, aborted: false, maxBatch: 0 };
    const objects = a.objects || [];
    if (!objects.length) return { values, errors, stats };

    if (device.rpmSupported === false && device.rpmRecheckAt <= performance.now()) device.rpmSupported = undefined;
    const maxObjects = Math.max(1, Math.min(parseInt(device.maxObjects) || DEFAULT_MAX_OBJECTS, device.rpmBatchSize || Infinity));
    const queue = (device.rpmSupported === false ? objects.map(o => [o]) : planBatches(objects, {
        maxApdu: device.maxApdu, maxObjects, propertyId, responseBytesPerObject: a.responseBytesPerObject
    })).map(batch => ({ batch, retried: false }));
    stats.batches = queue.length;

    let consecutiveSingleFailures = 0;
    let answered = false;       // the device answered something in this cycle
    let unanswered = 0;         // consecutive batches given up without any answer
    let sizeErrors = 0;
    let stop = false;
    let probing = null;

    const readSingle = async (obj) => {
        stats.requests++;
        return send(() => a.readOne(obj));
    };

    const fallbackBatch = async (batch) => {
        for (const obj of batch) {
            if (stop) { errors.push({ objectId: obj, error: 'skipped: device not responding' }); continue; }
            try {
                values.push({ objectId: obj, value: await readSingle(obj) });
                consecutiveSingleFailures = 0;
            } catch (err) {
                errors.push({ objectId: obj, error: String(err && err.message || err) });
                if (isTimeout(err) && ++consecutiveSingleFailures >= 2) stop = true;
            }
        }
    };

    // Reason 9 is ambiguous: RPM with one object tells "out of resources" (it works) from
    // "unrecognized service" (it fails too); then one ReadProperty confirms the fallback works.
    const probeUnsupported = (obj) => {
        if (!probing) {
            probing = (async () => {
                if (!a.readOne) return false;
                try {
                    stats.requests++;
                    await send(() => a.request([obj]));
                    return false;
                } catch (err) {
                    if (!isMaybeUnsupported(err)) return false;
                }
                try {
                    await readSingle(obj);
                    return true;
                } catch (_) { return false; }
            })();
        }
        return probing;
    };

    const fail = (batch, err) => {
        for (const obj of batch) errors.push({ objectId: obj, error: String(err && err.message || err) });
    };

    const handle = async (item) => {
        const { batch } = item;
        if (stop) return fail(batch, 'skipped: device not responding');
        if (device.rpmSupported === false) return fallbackBatch(batch);
        if (batch.length > device.rpmBatchSize) return requeueHalves(item);   // limit learned from another batch
        stats.maxBatch = Math.max(stats.maxBatch, batch.length);
        try {
            stats.requests++;
            const reply = await send(() => a.request(batch));
            answered = true;
            unanswered = 0;
            const r = parseReply(reply, batch, propertyId);
            values.push(...r.values);
            errors.push(...r.errors);
            if (device.rpmSupported === undefined) device.rpmSupported = true;
        } catch (err) {
            if (!isTimeout(err)) { answered = true; unanswered = 0; }
            if (isSizeError(err)) {
                if (batch.length > 1) return split(item);
                return fail(batch, err);
            }
            if (isMaybeUnsupported(err) && device.rpmSupported !== true) {
                const probe = await probeUnsupported(batch[0]);
                if (probe) {
                    if (!device.rpmFallbackLogged && logger && logger.warn) logger.warn('ReadPropertyMultiple not supported, falling back to ReadProperty');
                    device.rpmFallbackLogged = true;
                    device.rpmSupported = false;
                    device.rpmRecheckAt = performance.now() + RPM_RECHECK_MS;
                    stats.fallback = true;
                    return fallbackBatch(batch);
                }
            }
            if (isMaybeUnsupported(err)) {   // out of resources: smaller batches
                if (batch.length > 1) return split(item);
                return fail(batch, err);
            }
            if (isTimeout(err)) {
                stats.timeouts++;
                if (!item.retried) { stats.retries++; item.retried = true; return handle(item); }
                // A silent device must not cost a timeout for every batch.
                if (++unanswered >= (answered ? 3 : 2)) stop = true;
                if (stop || batch.length === 1) return fail(batch, err);
                // Last try in this cycle: halves, after the other batches. The size is not remembered.
                stats.splits++;
                queue.push(...halves(batch, true));
                return;
            }
            fail(batch, err);   // malformed reply or other error: lose only this batch
        }
    };

    const halves = (batch, retried) => {
        const half = Math.ceil(batch.length / 2);
        return [{ batch: batch.slice(0, half), retried }, { batch: batch.slice(half), retried }];
    };

    const requeueHalves = (item) => { queue.unshift(...halves(item.batch, false)); };

    // The device refused the size: remember the smaller one for the next cycles.
    const split = (item) => {
        stats.splits++;
        sizeErrors++;
        device.rpmBatchSize = Math.min(device.rpmBatchSize || Infinity, Math.ceil(item.batch.length / 2));
        requeueHalves(item);
    };

    const worker = async () => {
        while (queue.length) {
            const item = queue.shift();
            await handle(item);
        }
    };
    await Promise.all([...Array(concurrency)].map(worker));
    stats.aborted = stop;
    if (sizeErrors) _onSizeError(device);
    else _recoverBatchSize(device, !stats.timeouts && !stop && device.rpmSupported === true);
    // keep output deterministic: order like the input objects
    const order = new Map(objects.map((o, i) => [_key(o), i]));
    values.sort((x, y) => order.get(_key(x.objectId)) - order.get(_key(y.objectId)));
    return { values, errors, stats };
}

module.exports = {
    planBatches, readAll, parseReply, requestBytesFor, budget,
    isSizeError, isTimeout, isMaybeUnsupported,
    MAX_BVLC_APDU, DEFAULT_MAX_OBJECTS
};
