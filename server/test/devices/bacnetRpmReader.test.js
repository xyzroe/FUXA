'use strict';

const assert = require('node:assert/strict');
const rpm = require('../../runtime/devices/bacnet/rpm-reader');
const seg = require('../../runtime/devices/bacnet/segmentation');
const { BacnetDeviceSimulator } = require('../helpers/bacnetDeviceSimulator');

let Bacnet = null;
try { Bacnet = require('node-bacnet'); } catch { /* optional dependency */ }

const objs = (n, from) => [...Array(n)].map((_, i) => ({ type: 0, instance: (from || 1) + i }));
const PV = 85;

describe('BACnet RPM batch planning', function () {
    it('fits 92 objects per batch at 1476 and 29 at 480', function () {
        assert.deepEqual(rpm.planBatches(objs(200), { maxApdu: 1476, maxObjects: 1000 }).map(b => b.length), [92, 92, 16]);
        assert.deepEqual(rpm.planBatches(objs(60), { maxApdu: 480, maxObjects: 1000 }).map(b => b.length), [29, 29, 2]);
    });

    it('applies the object cap (default 50) and computes real request sizes', function () {
        assert.deepEqual(rpm.planBatches(objs(120), { maxApdu: 1476 }).map(b => b.length), [50, 50, 20]);
        assert.equal(rpm.requestBytesFor({ type: 0, instance: 1 }, 85), 9);
        assert.equal(rpm.requestBytesFor({ type: 0, instance: 1 }, 300), 10);
        // a large property id makes every spec bigger: still within the request budget
        for (const b of rpm.planBatches(objs(500), { maxApdu: 128, maxObjects: 1000, propertyId: 70000 })) {
            assert.ok(b.reduce((s, o) => s + rpm.requestBytesFor(o, 70000), 0) <= 128 - 4);
        }
    });

    it('returns nothing for no objects', async function () {
        assert.deepEqual(rpm.planBatches([], {}), []);
        const r = await rpm.readAll({ objects: [], request: () => { throw new Error('no'); } });
        assert.equal(r.values.length, 0);
    });
});

describe('BACnet RPM reader with fake requests', function () {
    const ok = (batch) => Promise.resolve({ values: batch.map(o => ({ objectId: o, values: [{ id: PV, value: [{ type: 4, value: o.instance }] }] })) });
    const abort = (r) => Object.assign(new Error('BacnetAbort - Reason:' + r), { bacnetAbortReason: r });

    it('halves on buffer overflow down to the working size and remembers it', async function () {
        const device = {};
        const sizes = [];
        const r = await rpm.readAll({ objects: objs(100), device, request: (b) => { sizes.push(b.length); return b.length > 12 ? Promise.reject(abort(1)) : ok(b); } });
        assert.equal(r.values.length, 100);
        assert.equal(r.errors.length, 0);
        assert.ok(device.rpmBatchSize <= 12);
        const before = sizes.length;
        const r2 = await rpm.readAll({ objects: objs(100), device, request: (b) => { sizes.push(b.length); return b.length > 12 ? Promise.reject(abort(1)) : ok(b); } });
        assert.equal(r2.values.length, 100);
        assert.ok(sizes.slice(before).every(n => n <= 12), 'second cycle starts at the remembered size');
    });

    it('retries a timeout once, then halves, and stops after 2 single failures', async function () {
        let calls = 0;
        const r = await rpm.readAll({ objects: objs(8), apduTimeout: 20, deadlineSlackMs: 5, request: () => { calls++; return new Promise(() => {}); } });
        assert.equal(r.values.length, 0);
        assert.equal(r.errors.length, 8);
        assert.equal(r.stats.aborted, true);
        assert.ok(calls < 20, `bounded attempts (${calls})`);
    });

    it('a lost callback hits the hard deadline', async function () {
        const t0 = Date.now();
        const r = await rpm.readAll({ objects: objs(1), apduTimeout: 30, deadlineSlackMs: 10, request: () => new Promise(() => {}) });
        assert.equal(r.errors.length, 1);
        assert.ok(Date.now() - t0 < 1000);
    });

    it('reason 9 with a failing ReadProperty probe is treated as out of resources', async function () {
        const device = {};
        const r = await rpm.readAll({ objects: objs(20), device,
            request: (b) => b.length > 5 ? Promise.reject(abort(9)) : ok(b),
            readOne: () => Promise.reject(new Error('BacnetAbort - Reason:9')) });
        assert.equal(r.values.length, 20);
        assert.notEqual(device.rpmSupported, false);
    });

    it('a malformed reply settles the batch as an error', async function () {
        const r = await rpm.readAll({ objects: objs(3), request: () => Promise.resolve({ nope: 1 }) });
        assert.equal(r.errors.length, 3);
        assert.match(r.errors[0].error, /malformed/);
    });
});

describe('BACnet RPM reader against the simulator', function () {
    this.timeout(30000);
    before(function () { if (!Bacnet) this.skip(); });

    let sim, client, nextPort = 47971;
    afterEach(async function () {
        if (client) { client.close(); client = null; }
        if (sim) { await sim.stop(); sim = null; }
    });

    async function setup(simOpts, objectCount) {
        sim = new BacnetDeviceSimulator(Object.assign({ objectCount: objectCount || 2 }, simOpts));
        const port = await sim.start();
        client = new Bacnet({ interface: '127.0.0.1', port: nextPort++, broadcastAddress: '127.0.0.1', apduTimeout: 600 });
        const address = `127.0.0.1:${port}`;
        const limiter = seg.createKeyedLimiter(2);
        const request = (batch) => limiter(address, () => new Promise((res, rej) =>
            client.readPropertyMultiple(address, batch.map(o => ({ objectId: o, properties: [{ id: PV }] })), (err, v) => err ? rej(err) : res(v))));
        const readOne = (o) => limiter(address, () => new Promise((res, rej) =>
            client.readProperty(address, o, PV, (err, v) => err ? rej(err) : res(v.values))));
        return { request, readOne, address };
    }

    for (const n of [1, 92, 93, 163, 164, 500, 1000]) {
        it(`reads ${n} objects completely`, async function () {
            const io = await setup({});
            const list = objs(n, 1001);
            const r = await rpm.readAll(Object.assign({ objects: list, device: { maxApdu: 1476, maxObjects: 200 }, apduTimeout: 600 }, io));
            assert.equal(r.errors.length, 0, JSON.stringify(r.errors.slice(0, 2)));
            assert.equal(r.values.length, n);
            assert.equal(r.values[n - 1].value[0].value, list[n - 1].instance + 0.5);
            assert.ok(sim.stats.maxResponseApdu <= 1476);
        });
    }

    it('never exceeds maxApdu 480 in either direction (no segmentation)', async function () {
        const io = await setup({ maxApdu: 480, segmentation: false });
        const r = await rpm.readAll(Object.assign({ objects: objs(300), device: { maxApdu: 480, maxObjects: 200 }, apduTimeout: 600 }, io));
        assert.equal(r.values.length, 300);
        assert.equal(sim.stats.aborts.length, 0);
        assert.ok(sim.stats.maxRequestApdu <= 480, `request ${sim.stats.maxRequestApdu}`);
        assert.ok(sim.stats.maxResponseApdu <= 480, `response ${sim.stats.maxResponseApdu}`);
    });

    it('adapts when the device thinks 1476 but takes only a few objects', async function () {
        const io = await setup({ rpmMaxObjects: 7 });
        const device = { maxApdu: 1476 };
        const r = await rpm.readAll(Object.assign({ objects: objs(100), device, apduTimeout: 600 }, io));
        assert.equal(r.values.length, 100);
        assert.ok(device.rpmBatchSize <= 7);
        assert.notEqual(device.rpmSupported, false);
    });

    it('1 bad object out of 200 still gives 199 values', async function () {
        const io = await setup({ errorObjects: [1050] });
        const r = await rpm.readAll(Object.assign({ objects: objs(200, 1001), device: {}, apduTimeout: 600 }, io));
        assert.equal(r.values.length, 199);
        assert.equal(r.errors.length, 1);
        assert.equal(r.errors[0].objectId.instance, 1050);
        assert.equal(r.errors[0].errorCode, 31);
    });

    it('a dropped batch loses only that batch (after one retry)', async function () {
        let n = 0;
        const io = await setup({ onRequest: ({ service }) => (service === 0x0E && (++n === 2 || n === 3)) ? 'drop' : undefined });
        const r = await rpm.readAll(Object.assign({ objects: objs(150), device: {}, apduTimeout: 300, concurrency: 1 }, io));
        // batch 2 dropped twice -> halved; both halves then succeed
        assert.equal(r.values.length, 150);
        assert.equal(r.stats.retries, 1);
        n = 0;
        sim.onRequest = ({ service }) => (service === 0x0E && ++n >= 2 && n <= 5) ? 'drop' : undefined;
        const r2 = await rpm.readAll(Object.assign({ objects: objs(150), device: {}, apduTimeout: 300, concurrency: 1 }, io));
        assert.equal(r2.values.length + r2.errors.length, 150);
        assert.ok(r2.values.length >= 100, `kept ${r2.values.length}`);
    });

    it('a malformed reply settles as an error, other batches keep values', async function () {
        let n = 0;
        const io = await setup({ onRequest: ({ service }) => (service === 0x0E && ++n === 1) ? 'malformed' : undefined });
        const r = await rpm.readAll(Object.assign({ objects: objs(120), device: {}, apduTimeout: 600 }, io));
        assert.equal(r.values.length, 70);
        assert.equal(r.errors.length, 50);
    });

    it('works through the ReadProperty fallback on an RPM-less device', async function () {
        const io = await setup({ rpmSupported: false });
        const device = {};
        const r = await rpm.readAll(Object.assign({ objects: objs(30), device, apduTimeout: 600 }, io));
        assert.equal(r.values.length, 30);
        assert.equal(device.rpmSupported, false);
        assert.equal(r.stats.fallback, true);
        const r2 = await rpm.readAll(Object.assign({ objects: objs(5), device, apduTimeout: 600 }, io));
        assert.equal(r2.values.length, 5);
    });

    it('reads OBJECT_NAME in small batches via propertyId', async function () {
        const io = await setup({});
        const address = io.address;
        const request = (batch) => new Promise((res, rej) =>
            client.readPropertyMultiple(address, batch.map(o => ({ objectId: o, properties: [{ id: 77 }] })), (err, v) => err ? rej(err) : res(v)));
        const r = await rpm.readAll({ objects: objs(45), propertyId: 77, device: { maxObjects: 20 }, responseBytesPerObject: 40, request, apduTimeout: 600 });
        assert.equal(r.values.length, 45);
        assert.equal(r.values[0].value[0].value, 'AI_0_1');
        assert.ok(Math.max(...sim.stats.rpmObjects) <= 20);
    });
});
