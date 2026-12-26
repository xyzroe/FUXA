'use strict';

const assert = require('assert').strict;
const { createDiagnostics } = require('../../runtime/devices/bacnet/diagnostics');

function setup(extra) {
    const lines = [];
    let t = 1000000;
    const logger = {};
    ['info', 'warn', 'error', 'debug'].forEach((l) => { logger[l] = (m) => lines.push({ l, m }); });
    const clock = { advance: (ms) => { t += ms; } };
    const d = createDiagnostics(Object.assign({ name: 'dev1', logger, now: () => t, env: {} }, extra));
    return { d, lines, clock };
}

describe('BACnet diagnostics', () => {
    it('logs the first error immediately and repeats as "same error x N"', () => {
        const { d, lines, clock } = setup();
        d.error('timeout', { peer: '10.0.0.5', service: 'rpm', invokeId: 3 });
        assert.equal(lines.length, 1);
        assert.match(lines[0].m, /error timeout peer=10\.0\.0\.5 invokeId=3 service=rpm/);
        for (let i = 0; i < 5; i++) { clock.advance(5000); d.error('timeout', { peer: '10.0.0.5', service: 'rpm' }); }
        assert.equal(lines.length, 1);
        clock.advance(40000);
        d.tick();
        assert.equal(lines.length, 2);
        assert.match(lines[1].m, /same error x 5 in 65 s: timeout/);
    });

    it('keeps a repeated error visible in every window', () => {
        const { d, lines, clock } = setup();
        for (let i = 0; i < 300; i++) { d.error('abort', { peer: 'p', code: 4 }); clock.advance(1000); }
        const firsts = lines.filter((x) => /^'dev1' bacnet: error abort/.test(x.m)).length;
        const repeats = lines.filter((x) => /same error x/.test(x.m)).length;
        assert.ok(firsts >= 4, `firsts=${firsts}`);
        assert.ok(repeats >= 4, `repeats=${repeats}`);
    });

    it('different peers are rate-limited separately', () => {
        const { d, lines } = setup();
        d.error('timeout', { peer: 'a' });
        d.error('timeout', { peer: 'b' });
        assert.equal(lines.length, 2);
    });

    it('first cycle is detailed and a summary is emitted every interval', () => {
        const { d, lines, clock } = setup();
        d.cycle({ objects: 164, batches: 4, largestRequest: 50, values: 164, tags: 166, errors: 0, durationMs: 120, okBatches: 4, replyTimesMs: [10, 30], batchSize: 50 });
        assert.match(lines[0].m, /first poll objects=164 batches=4 largestRequest=50 values=164 tags=166 errors=0 duration=120ms/);
        clock.advance(30000);
        d.cycle({ okBatches: 3, failedBatches: 1, timeouts: 1, aborts: { 4: 1 }, replyTimesMs: [50], batchSize: 25 });
        d.cycle({ skipped: true });
        assert.equal(lines.length, 1);
        clock.advance(30000);
        d.cycle({ okBatches: 4, replyTimesMs: [10] });
        const s = lines[lines.length - 1].m;
        assert.match(s, /summary 60s cycles=3 ok=11 failed=1 timeouts=1 aborts=4:1 reply avg\/max=25\/50ms skipped=1 batchSize=25/);
    });

    it('summary() returns window stats and resets', () => {
        const { d } = setup();
        d.cycle({ okBatches: 2, replyTimesMs: [10, 20] });
        const r = d.summary();
        assert.equal(r.okBatches, 2);
        assert.equal(r.replyAvgMs, 15);
        assert.equal(d.summary().okBatches, 0);
    });

    it('debug off adds no per-request lines; debug on does', () => {
        const off = setup();
        off.d.request({ peer: 'p', invokeId: 1, service: 'rpm', batchSize: 10 });
        assert.equal(off.lines.length, 0);
        const on = setup({ env: { FUXA_BACNET_DEBUG: '1' } });
        assert.equal(on.d.level, 'debug');
        on.d.request({ peer: 'p', invokeId: 1, service: 'rpm', batchSize: 10 });
        assert.equal(on.lines.length, 1);
        assert.match(on.lines[0].m, /request peer=p invokeId=1 service=rpm batchSize=10/);
    });

    it('never logs tag values', () => {
        const { d, lines } = setup({ level: 'debug' });
        d.error('read', { peer: 'p', value: 'SECRET42', values: [1, 2] });
        d.request({ peer: 'p', value: 'SECRET42' });
        assert.ok(lines.every((x) => !/SECRET42|values/.test(x.m)));
    });

    it('logs start, bind, discovery, tag check and hub lines', () => {
        const { d, lines } = setup();
        d.start({ version: '1.0', apduTimeout: 6000, batchCap: 50, maxInFlight: 2, address: '0.0.0.0:47808', sharedClients: 4 });
        d.connect({ address: '0.0.0.0:47808', error: true, code: 'EADDRINUSE', fallback: true });
        d.iAm({ address: '10.0.0.5', deviceId: 7, maxApdu: 480, segmentation: 3, vendorId: 5, accepted: false, reason: 'id not in tags' });
        d.tagCheck({ 7: { tags: 164, objects: 164 }, 8: { tags: 12, objects: 10 }, 9: { tags: 1, objects: 1 } }, [9]);
        d.hub({ unmatchedBySource: {}, malformed: 0, inFlight: 0 });
        d.hub({ unmatchedBySource: { '10.0.0.9': 2 }, malformed: 1, inFlight: 3 });
        const all = lines.map((x) => x.m).join('\n');
        assert.match(all, /sharedClients=4/);
        assert.match(all, /bind failed 0\.0\.0\.0:47808 code=EADDRINUSE sharedPortFallback=true/);
        assert.match(all, /ignored \(id not in tags\)/);
        assert.match(all, /tags per device 7:164 8:12\(10 objects\) 9:1$/m);
        assert.match(all, /not found: 9/);
        assert.match(all, /hub unmatched=2 \(10\.0\.0\.9:2\) malformed=1 inFlight=3/);
        assert.equal(lines.filter((x) => /hub/.test(x.m)).length, 1);
    });

    it('a throwing logger never crashes the caller', () => {
        const d = createDiagnostics({ logger: { info: () => { throw new Error('x'); }, warn: () => { throw new Error('x'); } }, env: {} });
        d.error('timeout', { peer: 'p' });
        d.cycle({ objects: 1 });
    });
});
