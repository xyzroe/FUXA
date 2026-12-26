'use strict';

// Local event-loop stalls, timeouts and recovery of the learned per-device state.

const assert = require('node:assert/strict');
const EventEmitter = require('node:events');
const sinon = require('sinon');
const utils = require('../../runtime/utils');
const hub = require('../../runtime/devices/bacnet/transport-hub');
const rpm = require('../../runtime/devices/bacnet/rpm-reader');
const seg = require('../../runtime/devices/bacnet/segmentation');
const { BacnetDeviceSimulator } = require('../helpers/bacnetDeviceSimulator');
const { startSimulatorProcess } = require('../helpers/bacnetSimulatorProcess');

let Bacnet = null;
try { Bacnet = require('node-bacnet'); } catch { /* optional dependency */ }

const sleep = (ms) => new Promise(r => setTimeout(r, ms));
const block = (ms) => { const end = performance.now() + ms; while (performance.now() < end) { /* blocked loop */ } };
const objs = (n) => Array.from({ length: n }, (_, i) => ({ type: 0, instance: i + 1 }));
const reply = (batch) => ({ values: batch.map(o => ({ objectId: o, values: [{ id: 85, value: [{ type: 4, value: o.instance }] }] })) });
const abort = (r) => Object.assign(new Error('BacnetAbort - Reason:' + r), { bacnetAbortReason: r });

describe('BACnet stall-aware timeout', function () {
    const { setStallTimeout, clearStallTimeout } = require('../../runtime/devices/bacnet/stall-timer');

    it('fires after the given time and can be cancelled', async function () {
        const t0 = performance.now();
        await new Promise(r => setStallTimeout(r, 200));
        assert.ok(performance.now() - t0 >= 190);
        let fired = false;
        clearStallTimeout(setStallTimeout(() => { fired = true; }, 20));
        clearStallTimeout(null);
        await sleep(60);
        assert.equal(fired, false);
    });

    it('does not count a blocked loop', async function () {
        let fired = false;
        const t = setStallTimeout(() => { fired = true; }, 200);
        block(500);
        await sleep(60);
        assert.equal(fired, false, 'still waiting right after the stall');
        await sleep(300);
        assert.equal(fired, true);
        clearStallTimeout(t);
    });

    it('fires in the end when the loop is blocked all the time', async function () {
        let fired = false;
        setStallTimeout(() => { fired = true; }, 80);
        for (let i = 0; i < 40 && !fired; i++) { block(80); await sleep(0); }
        assert.equal(fired, true);
    });
});

describe('BACnet RPM reader: timeouts and learned state', function () {
    this.timeout(20000);

    it('time in the device limiter queue does not count for the deadline', async function () {
        const limiter = seg.createKeyedLimiter(1);
        const busy = limiter('dev', () => sleep(400));      // e.g. a browse or a write
        const r = await rpm.readAll({ objects: objs(10), device: {}, apduTimeout: 100, deadlineSlackMs: 20,
            limit: (fn) => limiter('dev', fn), request: (b) => sleep(10).then(() => reply(b)) });
        await busy;
        assert.equal(r.values.length, 10);
        assert.equal(r.stats.timeouts, 0);
        assert.equal(r.stats.requests, 1);
    });

    it('a lost callback releases its limiter slot', async function () {
        const limiter = seg.createKeyedLimiter(1);
        await rpm.readAll({ objects: objs(1), device: {}, apduTimeout: 30, deadlineSlackMs: 5,
            limit: (fn) => limiter('dev', fn), request: () => new Promise(() => {}) });
        assert.equal(await limiter('dev', () => 'free'), 'free');
    });

    it('timeouts never change the batch size of the next cycles', async function () {
        const device = {};
        let down = true, calls = 0;
        const sizes = [];
        const request = (b) => { calls++; sizes.push(b.length); return down ? Promise.reject(new Error('ERR_TIMEOUT')) : Promise.resolve(reply(b)); };
        for (let i = 0; i < 5; i++) {
            const r = await rpm.readAll({ objects: objs(143), device, request });
            assert.equal(r.errors.length, 143);
            assert.equal(r.stats.aborted, true);
        }
        assert.ok(calls <= 5 * 5, `a silent device is given up quickly (${calls} requests)`);
        assert.equal(device.rpmBatchSize, undefined);
        down = false; sizes.length = 0;
        const r = await rpm.readAll({ objects: objs(143), device, request });
        assert.equal(r.values.length, 143);
        assert.deepEqual(sizes, [50, 50, 43], 'full batches at once');
    });

    it('a learned size is applied to the batches already planned', async function () {
        const sizes = [];
        const r = await rpm.readAll({ objects: objs(200), device: {}, concurrency: 1,
            request: (b) => { sizes.push(b.length); return b.length > 25 ? Promise.reject(abort(1)) : Promise.resolve(reply(b)); } });
        assert.equal(r.values.length, 200);
        assert.equal(sizes.filter(n => n > 25).length, 1, 'only the first batch is refused');
    });

    it('the batch size recovers after clean cycles, with back-off when growing fails', async function () {
        const device = {};
        let max = 12;
        let refused = 0;
        const cycle = () => rpm.readAll({ objects: objs(100), device,
            request: (b) => { if (b.length > max) { refused++; return Promise.reject(abort(1)); } return Promise.resolve(reply(b)); } });
        for (let i = 0; i < 1000; i++) assert.equal((await cycle()).errors.length, 0);
        assert.ok(device.rpmBatchSize <= 24);
        assert.ok(refused < 30, `few failed growth attempts (${refused})`);
        max = 1000;                 // the cause is gone
        for (let i = 0; i < 4000 && device.rpmBatchSize; i++) await cycle();
        assert.equal(device.rpmBatchSize, undefined, 'back to the full size');
    });

    it('RPM support is checked again after a while', async function () {
        const device = {};
        let supported = false;
        const args = { objects: objs(10), device, readOne: (o) => Promise.resolve([{ type: 4, value: o.instance }]),
            request: (b) => supported ? Promise.resolve(reply(b)) : Promise.reject(abort(9)) };
        assert.equal((await rpm.readAll(args)).values.length, 10);
        assert.equal(device.rpmSupported, false);
        supported = true;
        await rpm.readAll(args);
        assert.equal(device.rpmSupported, false, 'not in every cycle');
        device.rpmRecheckAt = 0;
        const r = await rpm.readAll(args);
        assert.equal(device.rpmSupported, true);
        assert.equal(r.stats.requests, 1);
    });
});

(Bacnet ? describe : describe.skip)('BACnet driver with a blocked event loop', function () {
    this.timeout(60000);
    const PORT = 48100 + Math.floor(Math.random() * 50);
    let sandbox, sims, devs;

    beforeEach(() => {
        sandbox = sinon.createSandbox();
        sandbox.stub(utils, 'getNetworkInterfaces').returns(['127.0.0.1']);
        sims = []; devs = [];
    });
    afterEach(async () => {
        for (const d of devs) await d.dev.disconnect();
        await Promise.all(sims.map(s => s.stop()));
        await hub.whenIdle();
        sandbox.restore();
        assert.equal(hub.openSocketCount(), 0);
    });

    function makeDriver(name, sim, count, opts) {
        const o = opts || {};
        delete require.cache[require.resolve('../../runtime/devices/bacnet')];
        const driver = require('../../runtime/devices/bacnet');
        const lines = [];
        const logger = {};
        for (const k of ['info', 'warn', 'error', 'debug']) logger[k] = (m) => lines.push(`${k}: ${m}`);
        const tags = {};
        for (let i = 0; i < count; i++) {
            const id = `${name}_${i}`;
            tags[id] = Object.assign({ id, name: id, address: `0-${2001 + i}`, memaddress: String(sim.deviceId), type: 'number' }, o.tag && o.tag(i));
        }
        const data = { id: name, name, tags, property: Object.assign({ address: `127.0.0.1:${PORT}`,
            broadcastAddress: `127.0.0.1:${sim.port}`, adpuTimeout: 800 }, o.property) };
        const dev = driver.create(data, logger, new EventEmitter(), { require: () => Bacnet }, {});
        dev.load(data);
        const d = { dev, lines };
        devs.push(d);
        return d;
    }

    it('replies that arrived during the stall are used: no timeout, no retry, full batches', async function () {
        const counts = [143, 100, 83, 100];
        const ds = [];
        for (let i = 0; i < counts.length; i++) {
            const sim = await startSimulatorProcess({ deviceId: 700 + i, objectCount: 200 });
            sims.push(sim);
            ds.push(makeDriver(`stall${i}`, sim, counts[i]));
        }
        await Promise.all(ds.map(d => d.dev.connect()));
        const cycles = 5;
        for (let i = 0; i < cycles; i++) {
            const polls = ds.map(d => d.dev.polling());
            await new Promise(r => setImmediate(r));    // the requests are on the wire
            block(2000);                                // longer than apduTimeout + slack
            await Promise.all(polls);
        }
        for (let i = 0; i < counts.length; i++) {
            const st = await sims[i].stats();
            const batches = Math.ceil(counts[i] / 50);
            assert.equal(st.rpmRequests, cycles * batches, `dev${i}: no repeated request`);
            assert.equal(st.readProperty, 0);
            assert.ok(!ds[i].lines.some(l => /error/.test(l) && !/errors=0/.test(l)), ds[i].lines.join('\n'));
            assert.equal(ds[i].dev.getValue(`stall${i}_${counts[i] - 1}`).value, 2001 + counts[i] - 1 + 0.5);
        }
    });

    it('a stall during discovery does not fail the connect', async function () {
        const sim = await startSimulatorProcess({ deviceId: 710, objectCount: 20 });
        sims.push(sim);
        const d = makeDriver('disc', sim, 10);
        const p = d.dev.connect();
        await new Promise(r => setImmediate(r));
        block(6000);        // longer than the whole discovery time
        await p;
        assert.equal(d.dev.isConnected(), true);
    });

    it('the first Who-Is is sent although the socket is still binding', async function () {
        const sim = new BacnetDeviceSimulator({ deviceId: 720, objectCount: 20 });
        await sim.start();
        sims.push(sim);
        const d = makeDriver('first', sim, 10);
        const t0 = performance.now();
        await d.dev.connect();
        assert.ok(performance.now() - t0 < 800, 'did not wait for the second Who-Is');
        assert.ok(!d.lines.some(l => /before listening/.test(l)));
    });

    it('a slow cycle is not doubled by the next polls', async function () {
        let active = 0, maxActive = 0;
        const sim = new BacnetDeviceSimulator({ deviceId: 730, objectCount: 220, onRequest: ({ service }) => {
            if (service !== 0x0E) return undefined;
            maxActive = Math.max(maxActive, ++active);
            setTimeout(() => active--, 295);
            return { delay: 300 };
        } });
        await sim.start();
        sims.push(sim);
        const d = makeDriver('slow', sim, 200);
        await d.dev.connect();
        const first = d.dev.polling();
        for (let i = 0; i < 5; i++) { await sleep(60); await d.dev.polling(); }
        await first;
        assert.equal(sim.stats.rpmRequests, 4, 'one cycle only');
        assert.ok(maxActive <= 2);
        await d.dev.polling();
        assert.equal(sim.stats.rpmRequests, 8, 'polling continues');
    });

    it('maxObjectsPerRequest is applied', async function () {
        const sim = new BacnetDeviceSimulator({ deviceId: 740, objectCount: 120 });
        await sim.start();
        sims.push(sim);
        const d = makeDriver('cap', sim, 100, { property: { maxObjectsPerRequest: 20 } });
        await d.dev.connect();
        await d.dev.polling();
        assert.deepEqual(sim.stats.rpmObjects, [20, 20, 20, 20, 20]);
    });

    it('DAQ gets a tag only when its settings ask for it, not in every poll', async function () {
        const sim = new BacnetDeviceSimulator({ deviceId: 750, objectCount: 20 });
        await sim.start();
        sims.push(sim);
        const daq = [{ enabled: true, changed: true, interval: 60 }, { enabled: true, changed: false, interval: 60 }, { enabled: false }];
        const d = makeDriver('daq', sim, 3, { tag: (i) => ({ daq: daq[i] }) });
        const saved = [];
        d.dev.bindAddDaq((tags) => saved.push(...Object.values(tags)));
        await d.dev.connect();
        await d.dev.polling();
        assert.deepEqual(saved.map(t => [t.id, t.value]), [['daq_0', 2001.5], ['daq_1', 2002.5]]);
        await d.dev.polling();                      // see tagDaqToSave: starts the interval of a 'changed' tag
        saved.length = 0;
        for (let i = 0; i < 5; i++) await d.dev.polling();
        assert.deepEqual(saved, [], 'unchanged values inside the interval');
        assert.equal(d.dev.getValue('daq_2').value, 2003.5, 'live value is still updated');
    });
});
