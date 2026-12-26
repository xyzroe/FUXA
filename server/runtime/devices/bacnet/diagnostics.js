'use strict';

/**
 * BACnet diagnostics: short, rate-limited log lines that let a user log identify a problem.
 * Never logs tag values. Per-request lines only with FUXA_BACNET_DEBUG=1 (or level 'debug').
 */

const DEFAULT_INTERVAL_MS = 60000;
// Whitelisted detail fields; anything else (e.g. values) is dropped.
const DETAIL_FIELDS = ['peer', 'invokeId', 'service', 'batchSize', 'objectRange', 'elapsedMs', 'code', 'reason', 'deviceId', 'message'];

function isDebugEnv(env) {
    const v = env && env.FUXA_BACNET_DEBUG;
    return v === '1' || v === 'true';
}

function formatDetail(detail) {
    if (!detail || typeof detail !== 'object') {
        return detail === undefined || detail === null ? '' : String(detail);
    }
    return DETAIL_FIELDS
        .filter((k) => detail[k] !== undefined && detail[k] !== null && detail[k] !== '')
        .map((k) => `${k}=${detail[k]}`)
        .join(' ');
}

function errorKey(kind, detail) {
    const d = detail && typeof detail === 'object' ? detail : {};
    return [kind, d.peer || '', d.service || '', d.code || ''].join('|');
}

function emptyWindow() {
    return {
        cycles: 0, okBatches: 0, failedBatches: 0, timeouts: 0, aborts: {},
        replyCount: 0, replyTotalMs: 0, replyMaxMs: 0, skipped: 0, batchSize: null,
    };
}

function createDiagnostics(options) {
    const opts = options || {};
    const name = opts.name || 'bacnet';
    const logger = opts.logger || console;
    const now = typeof opts.now === 'function' ? opts.now : Date.now;
    const intervalMs = opts.intervalMs > 0 ? opts.intervalMs : DEFAULT_INTERVAL_MS;
    const level = opts.level || (isDebugEnv(opts.env || process.env) ? 'debug' : 'normal');
    const debug = level === 'debug';
    const prefix = `'${name}' bacnet:`;

    const log = (fn, msg) => {
        const f = (logger && typeof logger[fn] === 'function') ? logger[fn] : (logger && logger.info);
        try { f.call(logger, `${prefix} ${msg}`); } catch (e) { /* logging must never throw */ }
    };

    let firstCycleLogged = false;
    let win = emptyWindow();
    let windowStart = now();
    const errors = new Map(); // key -> {kind, detail, firstAt, count(repeats since last line)}
    let totals = { cycles: 0, errors: 0 };

    function flushErrors(force) {
        const t = now();
        for (const [key, e] of errors) {
            if (force || t - e.firstAt >= intervalMs) {
                if (e.count > 0) {
                    const secs = Math.max(1, Math.round((t - e.firstAt) / 1000));
                    log('warn', `same error x ${e.count} in ${secs} s: ${e.kind} ${formatDetail(e.detail)}`.trim());
                }
                errors.delete(key);
            }
        }
    }

    function tick() {
        flushErrors(false);
        if (now() - windowStart >= intervalMs) {
            summary();
        }
    }

    function start(info) {
        const i = info || {};
        log('info', `start node-bacnet=${i.version || '?'} apduTimeout=${i.apduTimeout}ms batchCap=${i.batchCap} ` +
            `maxInFlight=${i.maxInFlight} address=${i.address || '?'} sharedClients=${i.sharedClients || 1}`);
    }

    function connect(info) {
        const i = info || {};
        if (i.error) {
            log('error', `bind failed ${i.address || ''} code=${i.code || i.error} sharedPortFallback=${!!i.fallback}`.replace(/  +/g, ' '));
        } else {
            log('info', `bound ${i.address || ''} sharedPortFallback=${!!i.fallback}`.replace(/  +/g, ' '));
        }
    }

    function whoIs(target) {
        log('info', `who-is ${target || 'broadcast'}`);
    }

    function iAm(d) {
        const x = d || {};
        log('info', `i-am from=${x.address} deviceId=${x.deviceId} maxApdu=${x.maxApdu} segmentation=${x.segmentation} ` +
            `vendorId=${x.vendorId} ${x.accepted ? 'accepted' : 'ignored'}${x.reason ? ' (' + x.reason + ')' : ''}`);
    }

    /** perDevice: id -> { tags, objects }, objects are shown when Tags share them */
    function tagCheck(perDevice, unmatchedIds) {
        const parts = Object.keys(perDevice || {}).map((id) => {
            const { tags, objects } = perDevice[id];
            return `${id}:${tags}${objects !== tags ? `(${objects} objects)` : ''}`;
        });
        log('info', `tags per device ${parts.join(' ') || 'none'}`);
        if (unmatchedIds && unmatchedIds.length) {
            log('warn', `tags reference device ids not found: ${unmatchedIds.join(',')}`);
        }
    }

    function cycle(stats) {
        const s = stats || {};
        totals.cycles++;
        if (s.skipped) {
            win.skipped++;
            tick();
            return;
        }
        win.cycles++;
        win.okBatches += s.okBatches || 0;
        win.failedBatches += s.failedBatches || 0;
        win.timeouts += s.timeouts || 0;
        Object.keys(s.aborts || {}).forEach((code) => { win.aborts[code] = (win.aborts[code] || 0) + s.aborts[code]; });
        (s.replyTimesMs || []).forEach((ms) => {
            win.replyCount++;
            win.replyTotalMs += ms;
            if (ms > win.replyMaxMs) win.replyMaxMs = ms;
        });
        if (s.batchSize !== undefined) win.batchSize = s.batchSize;
        if (!firstCycleLogged) {
            firstCycleLogged = true;
            log('info', `first poll objects=${s.objects || 0} batches=${s.batches || 0} largestRequest=${s.largestRequest || 0} ` +
                `values=${s.values || 0} tags=${s.tags || 0} errors=${s.errors || 0} duration=${s.durationMs || 0}ms`);
        }
        tick();
    }

    function request(detail) {
        if (!debug) return;
        log('debug', `request ${formatDetail(detail)}`);
    }

    function error(kind, detail) {
        totals.errors++;
        const key = errorKey(kind, detail);
        const e = errors.get(key);
        if (e && now() - e.firstAt < intervalMs) {
            e.count++;
            e.detail = detail;
            return;
        }
        if (e) flushErrors(false);
        errors.set(key, { kind, detail, firstAt: now(), count: 0 });
        log('warn', `error ${kind} ${formatDetail(detail)}`.trim());
    }

    function hub(stats) {
        const h = stats || {};
        const unmatched = h.unmatchedBySource || {};
        const unmatchedTotal = Object.keys(unmatched).reduce((a, k) => a + unmatched[k], 0);
        if (!unmatchedTotal && !h.malformed && !h.inFlight) return;
        const src = Object.keys(unmatched).map((k) => `${k}:${unmatched[k]}`).join(' ');
        log('info', `hub unmatched=${unmatchedTotal}${src ? ' (' + src + ')' : ''} malformed=${h.malformed || 0} inFlight=${h.inFlight || 0}`);
    }

    function summary() {
        flushErrors(true);
        const w = win;
        const result = {
            cycles: w.cycles, okBatches: w.okBatches, failedBatches: w.failedBatches, timeouts: w.timeouts,
            aborts: Object.assign({}, w.aborts), replyAvgMs: w.replyCount ? Math.round(w.replyTotalMs / w.replyCount) : 0,
            replyMaxMs: w.replyMaxMs, skipped: w.skipped, batchSize: w.batchSize,
        };
        if (w.cycles || w.skipped) {
            const ab = Object.keys(result.aborts).map((k) => `${k}:${result.aborts[k]}`).join(',') || '0';
            log('info', `summary ${Math.round((now() - windowStart) / 1000)}s cycles=${result.cycles} ok=${result.okBatches} ` +
                `failed=${result.failedBatches} timeouts=${result.timeouts} aborts=${ab} reply avg/max=${result.replyAvgMs}/${result.replyMaxMs}ms ` +
                `skipped=${result.skipped} batchSize=${result.batchSize === null ? '?' : result.batchSize}`);
        }
        win = emptyWindow();
        windowStart = now();
        return result;
    }

    return { level, start, connect, whoIs, iAm, tagCheck, cycle, request, error, hub, summary, tick, totals: () => Object.assign({}, totals) };
}

module.exports = { createDiagnostics, formatDetail, DEFAULT_INTERVAL_MS };
