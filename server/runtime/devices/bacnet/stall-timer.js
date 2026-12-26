'use strict';

/**
 * Timeouts that do not count time during which the local event loop was blocked.
 *
 * After a long synchronous stall Node runs expired timers BEFORE it reads the UDP socket, so a
 * plain setTimeout() reports "no reply" for a reply that is already waiting in the socket buffer.
 * setStallTimeout() waits in short slices. A slice that fires much too late means that the loop
 * was blocked: it is not counted, and the pending datagrams are handled during the next slice.
 * The number of uncounted slices is limited, so the timeout always fires in the end.
 */

const SLICES = 8;
const MAX_SLICE_MS = 500;
const STALL_MS = 50;        // a slice this late means a blocked loop, not timer jitter

function setStallTimeout(fn, ms) {
    const total = Math.max(1, Number(ms) || 1);
    const slice = Math.min(MAX_SLICE_MS, Math.max(1, Math.ceil(total / SLICES)));
    const handle = { timer: null, done: false, ref: true };
    let left = total;
    let spare = Math.ceil(total / slice);
    const arm = () => {
        const wait = Math.min(slice, left);
        const start = performance.now();
        handle.timer = setTimeout(() => {
            if (handle.done) return;
            const late = performance.now() - start - wait;
            if (late > STALL_MS && spare > 0) spare--;
            else left -= wait;
            if (left > 0) return arm();
            handle.done = true;
            fn();
        }, wait);
        if (!handle.ref && handle.timer.unref) handle.timer.unref();
    };
    handle.unref = () => {
        handle.ref = false;
        if (handle.timer && handle.timer.unref) handle.timer.unref();
        return handle;
    };
    arm();
    return handle;
}

function clearStallTimeout(handle) {
    if (!handle) return;
    handle.done = true;
    clearTimeout(handle.timer);
}

/**
 * Replace the request timeout of a node-bacnet client with a stall-aware one.
 * Feature detection: a mock or another library version is left untouched.
 */
function patchRequestTimeout(client) {
    if (!client || client.__fuxaTimeoutPatched || typeof client._addCallback !== 'function' ||
        !client._invokeStore || !client._settings || !(client._settings.apduTimeout > 0)) {
        return false;
    }
    client._addCallback = function (id, callback) {
        const store = this._invokeStore;
        const settle = (err, data) => {
            clearStallTimeout(timer);
            if (store[id] === settle) delete store[id];
            callback(err, data);
        };
        const timer = setStallTimeout(() => settle(new Error('ERR_TIMEOUT')), this._settings.apduTimeout);
        store[id] = settle;
    };
    client.__fuxaTimeoutPatched = true;
    return true;
}

module.exports = { setStallTimeout, clearStallTimeout, patchRequestTimeout };
