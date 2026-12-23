'use strict';

/**
 * BACnet device discovery for the FUXA BACnet driver.
 *
 * discover(client, {target, expectedIds, timeoutMs, readProperty}) -> Promise<{devices, reason}>
 *  - unicast target: only I-Am from that address is accepted
 *  - broadcast (or no target): every I-Am is collected
 *  - expectedIds (device ids used by tags): resolve only when one of them is found
 *  - Who-Is sent at 0, 1 and 3 s; silent unicast device is probed via the wildcard Device instance
 *  - the I-Am listener and every timer are removed on finish or cancel()
 */

const DEFAULT_PORT = 47808;
const WILDCARD_INSTANCE = 4194303;
const OBJECT_TYPE_DEVICE = 8;
const PROP_OBJECT_IDENTIFIER = 75;
const PROP_MAX_APDU = 62;
const PROP_SEGMENTATION = 107;
const SEGMENTATION_NONE = 3;

function parseAddress(addr) {
    if (addr && typeof addr === 'object') {
        addr = addr.address;
    }
    if (typeof addr !== 'string' || !addr.trim()) {
        return null;
    }
    const s = addr.trim();
    const m = /^(.*):(\d+)$/.exec(s);
    if (m && m[1].indexOf(':') === -1) {
        return { host: m[1], port: parseInt(m[2], 10) };
    }
    return { host: s, port: DEFAULT_PORT };
}

function sameAddress(a, b) {
    const pa = parseAddress(a), pb = parseAddress(b);
    return !!(pa && pb && pa.host === pb.host && pa.port === pb.port);
}

function isBroadcastAddress(addr) {
    const p = parseAddress(addr);
    if (!p) {
        return true;
    }
    return p.host === '255.255.255.255' || /\.255$/.test(p.host) || p.host === '0.0.0.0';
}

function senderOf(msg) {
    if (!msg) {
        return null;
    }
    const h = msg.header || {};
    if (h.sender) {
        return typeof h.sender === 'string' ? h.sender : h.sender.address;
    }
    return msg.address || null;
}

function firstValue(rp) {
    if (rp && Array.isArray(rp.values) && rp.values.length) {
        return rp.values[0].value;
    }
    return rp;
}

function discover(client, options) {
    const opts = options || {};
    const target = opts.target;
    const unicast = opts.broadcast === undefined ? !isBroadcastAddress(target) : !opts.broadcast;
    const expected = new Set((opts.expectedIds || []).map(Number).filter((n) => Number.isFinite(n)));
    const timeoutMs = opts.timeoutMs || 5000;
    const schedule = opts.whoIsSchedule || [0, 1000, 3000];
    const probeAfterMs = opts.probeAfterMs === undefined ? 2000 : opts.probeAfterMs;
    const lingerMs = opts.lingerMs === undefined ? 1000 : opts.lingerMs;
    const readProperty = opts.readProperty;
    const setT = opts.setTimeout || setTimeout;
    const clearT = opts.clearTimeout || clearTimeout;
    const targetStr = target && typeof target === 'object' ? target.address : target;

    const devices = {};
    const ignored = [];
    const timers = new Set();
    let sentWhoIs = 0;
    let probeError = null;
    let finished = false;
    let resolved = false;
    let resolveFn, rejectFn;

    const promise = new Promise((resolve, reject) => { resolveFn = resolve; rejectFn = reject; });

    function later(fn, ms) {
        const t = setT(() => { timers.delete(t); fn(); }, ms);
        timers.add(t);
        return t;
    }
    function cleanup() {
        finished = true;
        for (const t of timers) {
            clearT(t);
        }
        timers.clear();
        if (typeof client.removeListener === 'function') {
            client.removeListener('iAm', onIAm);
        }
    }
    function satisfied() {
        const ids = Object.keys(devices).map(Number);
        if (!ids.length) {
            return false;
        }
        return expected.size === 0 || ids.some((id) => expected.has(id));
    }
    function succeed(reason) {
        if (resolved || finished) {
            return;
        }
        resolved = true;
        // keep listening briefly so later I-Ams still extend the list
        const done = () => { cleanup(); };
        if (lingerMs > 0 && !unicast) {
            for (const t of timers) {
                clearT(t);
            }
            timers.clear();
            later(done, lingerMs);
        } else {
            done();
        }
        resolveFn({ devices, reason });
    }
    function fail() {
        if (resolved || finished) {
            return;
        }
        cleanup();
        const seen = Object.keys(devices).map((id) => `${id}@${devices[id].address}`);
        const parts = [
            `BACnet discovery failed: sent Who-Is x${sentWhoIs} to ${unicast ? targetStr : 'broadcast' + (targetStr ? ' ' + targetStr : '')}`,
            `waited ${timeoutMs} ms`,
        ];
        if (expected.size) {
            parts.push(`expected device id(s) ${[...expected].join(', ')}`);
        }
        parts.push(seen.length ? `accepted I-Am: ${seen.join(', ')} (none matches the expected ids)` : 'no matching I-Am received');
        if (ignored.length) {
            parts.push(`ignored I-Am: ${ignored.slice(0, 10).map((i) => `${i.id}@${i.address} (${i.why})`).join(', ')}`);
        }
        if (probeError) {
            parts.push(`direct probe of Device ${WILDCARD_INSTANCE} failed: ${probeError}`);
        }
        const err = new Error(parts.join('; '));
        err.devices = devices;
        err.ignored = ignored;
        rejectFn(err);
    }
    function addDevice(dev) {
        if (devices[dev.id]) {
            return;
        }
        devices[dev.id] = dev;
    }
    function onIAm(msg) {
        if (finished) {
            return;
        }
        const payload = (msg && msg.payload) || {};
        const id = payload.deviceId;
        if (id === undefined || id === null) {
            return;
        }
        const address = senderOf(msg);
        if (unicast && !sameAddress(address, targetStr)) {
            ignored.push({ id, address, why: `not from target ${targetStr}` });
            return;
        }
        addDevice({
            ...payload,
            ...(msg.header || {}),
            address: address,
            id: id,
            name: 'DeviceId ' + id,
        });
        if (satisfied()) {
            succeed('iAm');
        }
    }
    function sendWhoIs() {
        if (finished || resolved) {
            return;
        }
        try {
            sentWhoIs++;
            if (unicast) {
                client.whoIs(target && typeof target === 'object' ? target : targetStr);
            } else {
                client.whoIs();
            }
        } catch (err) {
            probeError = probeError || `whoIs: ${err && err.message ? err.message : err}`;
        }
    }
    async function probe() {
        if (finished || resolved || !unicast || typeof readProperty !== 'function' || Object.keys(devices).length) {
            return;
        }
        let id;
        try {
            const v = firstValue(await readProperty(targetStr, { type: OBJECT_TYPE_DEVICE, instance: WILDCARD_INSTANCE }, PROP_OBJECT_IDENTIFIER));
            id = v && typeof v === 'object' ? v.instance : v;
            if (!Number.isFinite(Number(id))) {
                throw new Error('no object identifier in reply');
            }
            id = Number(id);
        } catch (err) {
            probeError = err && err.message ? err.message : String(err);
            return;
        }
        if (finished || resolved) {
            return;
        }
        const devObj = { type: OBJECT_TYPE_DEVICE, instance: id };
        let maxApdu = 480, segmentation = SEGMENTATION_NONE;
        try {
            const m = Number(firstValue(await readProperty(targetStr, devObj, PROP_MAX_APDU)));
            if (Number.isFinite(m) && m > 0) {
                maxApdu = m;
            }
            const s = Number(firstValue(await readProperty(targetStr, devObj, PROP_SEGMENTATION)));
            if (Number.isFinite(s)) {
                segmentation = s;
            }
        } catch (err) {
            maxApdu = 480;
            segmentation = SEGMENTATION_NONE;
        }
        if (finished || resolved) {
            return;
        }
        addDevice({ deviceId: id, maxApdu, segmentation, address: targetStr, id, name: 'DeviceId ' + id, probed: true });
        if (satisfied()) {
            succeed('probe');
        } else {
            ignored.push({ id, address: targetStr, why: 'probed id not expected' });
        }
    }

    client.on('iAm', onIAm);
    for (const ms of schedule) {
        if (ms <= 0) {
            sendWhoIs();
        } else {
            later(sendWhoIs, ms);
        }
    }
    if (unicast && typeof readProperty === 'function') {
        later(() => { probe(); }, probeAfterMs);
    }
    later(fail, timeoutMs);

    promise.cancel = () => {
        if (!finished) {
            cleanup();
            if (!resolved) {
                resolved = true;
                rejectFn(new Error('BACnet discovery cancelled'));
            }
        }
    };
    promise.pendingTimers = () => timers.size;
    return promise;
}

module.exports = { discover, parseAddress, sameAddress, isBroadcastAddress, WILDCARD_INSTANCE };
