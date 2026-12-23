'use strict';

const assert = require('node:assert/strict');
const EventEmitter = require('node:events');
const sinon = require('sinon');
const { discover } = require('../../runtime/devices/bacnet/discovery');

function fakeClient() {
    const c = new EventEmitter();
    c.whoIsCalls = [];
    c.whoIs = (r) => { c.whoIsCalls.push(r); };
    c.iam = (id, address) => c.emit('iAm', { payload: { deviceId: id, maxApdu: 1476, segmentation: 0 }, header: { sender: { address } } });
    return c;
}

describe('BACnet discovery', function () {
    let clock;
    beforeEach(() => { clock = sinon.useFakeTimers(); });
    afterEach(() => { clock.restore(); });

    it('ignores a foreign I-Am for a unicast target and accepts the target', async function () {
        const c = fakeClient();
        const p = discover(c, { target: '10.0.0.5', timeoutMs: 5000 });
        c.iam(99, '10.0.0.9');
        c.iam(7, '10.0.0.5:47808');
        const r = await p;
        assert.deepEqual(Object.keys(r.devices), ['7']);
        assert.equal(r.reason, 'iAm');
        assert.equal(c.whoIsCalls[0], '10.0.0.5');
        assert.equal(c.listenerCount('iAm'), 0);
        assert.equal(p.pendingTimers(), 0);
    });

    it('sends Who-Is at 0, 1 and 3 s and passes {address} targets through', async function () {
        const c = fakeClient();
        const p = discover(c, { target: { address: '10.0.0.5' }, timeoutMs: 5000 });
        p.catch(() => {});
        await clock.tickAsync(3100);
        assert.equal(c.whoIsCalls.length, 3);
        assert.deepEqual(c.whoIsCalls[2], { address: '10.0.0.5' });
        await clock.tickAsync(3000);
        await assert.rejects(p);
    });

    it('connects a device silent to Who-Is through the wildcard probe', async function () {
        const c = fakeClient();
        const calls = [];
        const readProperty = async (addr, obj, prop) => {
            calls.push([obj.instance, prop]);
            if (prop === 75) { return { values: [{ value: { type: 8, instance: 1234 } }] }; }
            throw new Error('unsupported');
        };
        const p = discover(c, { target: '10.0.0.5', expectedIds: [1234], timeoutMs: 5000, readProperty });
        await clock.tickAsync(2100);
        const r = await p;
        assert.equal(r.reason, 'probe');
        assert.equal(r.devices[1234].maxApdu, 480);
        assert.equal(r.devices[1234].segmentation, 3);
        assert.deepEqual(calls[0], [4194303, 75]);
        assert.equal(p.pendingTimers(), 0);
    });

    it('waits for an expected id; duplicates and late I-Ams are harmless', async function () {
        const c = fakeClient();
        const p = discover(c, { target: '255.255.255.255', expectedIds: [5], timeoutMs: 5000, lingerMs: 500 });
        c.iam(3, '10.0.0.3');
        c.iam(3, '10.0.0.3');
        c.iam(5, '10.0.0.4');
        const r = await p;
        c.iam(6, '10.0.0.6');
        assert.deepEqual(Object.keys(r.devices).sort(), ['3', '5', '6']);
        await clock.tickAsync(600);
        assert.equal(c.listenerCount('iAm'), 0);
        c.iam(8, '10.0.0.8');
        assert.equal(r.devices[8], undefined);
    });

    it('rejects with an Error naming the target and the ignored I-Ams; late I-Am harmless', async function () {
        const c = fakeClient();
        const p = discover(c, { target: '10.0.0.5', expectedIds: [1], timeoutMs: 5000 });
        c.iam(2, '10.0.0.6');
        const check = assert.rejects(p, (err) => {
            assert.ok(err instanceof Error);
            assert.match(err.message, /10\.0\.0\.5/);
            assert.match(err.message, /2@10\.0\.0\.6/);
            return true;
        });
        await clock.tickAsync(5000);
        await check;
        c.iam(1, '10.0.0.5');
        assert.equal(c.listenerCount('iAm'), 0);
        assert.equal(p.pendingTimers(), 0);
    });

    it('cancel removes listener and timers', async function () {
        const c = fakeClient();
        const p = discover(c, { target: '10.0.0.5', timeoutMs: 5000, readProperty: async () => 1 });
        const check = assert.rejects(p, /cancelled/);
        p.cancel();
        await check;
        assert.equal(c.listenerCount('iAm'), 0);
        assert.equal(p.pendingTimers(), 0);
        assert.equal(clock.countTimers(), 0);
    });
});
