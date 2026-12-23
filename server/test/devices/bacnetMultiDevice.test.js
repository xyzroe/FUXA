'use strict';

// End-to-end: the full FUXA BACnet driver (shared transport, discovery, batched reads) against UDP simulators.

const assert = require('node:assert/strict');
const EventEmitter = require('node:events');
const sinon = require('sinon');
const utils = require('../../runtime/utils');
const hub = require('../../runtime/devices/bacnet/transport-hub');
const { BacnetDeviceSimulator } = require('../helpers/bacnetDeviceSimulator');

let Bacnet = null;
try { Bacnet = require('node-bacnet'); } catch { /* optional dependency */ }

const sleep = (ms) => new Promise(r => setTimeout(r, ms));
const PORT = 47900 + Math.floor(Math.random() * 50);

(Bacnet ? describe : describe.skip)('BACnet driver end-to-end (simulators)', function () {
    this.timeout(60000);
    let sandbox, sims, drivers, unhandled;
    const onUnhandled = (r) => unhandled.push(r);

    beforeEach(() => {
        sandbox = sinon.createSandbox();
        sandbox.stub(utils, 'getNetworkInterfaces').returns(['127.0.0.1']);
        sims = []; drivers = []; unhandled = [];
        process.on('unhandledRejection', onUnhandled);
    });

    afterEach(async () => {
        for (const d of drivers) { try { await d.dev.disconnect(); } catch { /* ignore */ } }
        await Promise.all(sims.map(s => s.stop()));
        await sleep(30);
        await hub.whenIdle();
        process.removeListener('unhandledRejection', onUnhandled);
        sandbox.restore();
        assert.equal(hub.openSocketCount(), 0, 'no socket left open');
        assert.deepEqual(unhandled, [], 'no unhandled rejection');
    });

    async function startSim(opts, port) {
        const s = new BacnetDeviceSimulator(opts);
        await s.start(port);
        sims.push(s);
        return s;
    }

    function makeDriver(name, sim, tagInstances, extra) {
        delete require.cache[require.resolve('../../runtime/devices/bacnet')];
        const driver = require('../../runtime/devices/bacnet');
        const lines = [];
        const logger = {};
        for (const k of ['info', 'warn', 'error', 'debug']) logger[k] = (m) => lines.push(`${k}: ${m}`);
        const tags = {};
        for (const inst of tagInstances) {
            const id = `${name}_t${inst}`;
            tags[id] = { id, name: id, address: `0-${inst}`, memaddress: String(sim.deviceId), type: 'number' };
        }
        for (const [id, inst] of (extra && extra.foreignTags) || []) {
            tags[`${name}_f${inst}`] = { id: `${name}_f${inst}`, name: 'f', address: `0-${inst}`, memaddress: String(id), type: 'number' };
        }
        const data = { id: name, name, tags, property: { address: `127.0.0.1:${PORT}`, broadcastAddress: `127.0.0.1:${sim.port}`, adpuTimeout: 800 } };
        const events = new EventEmitter();
        const dev = driver.create(data, logger, events, { require: () => Bacnet }, {});
        dev.load(data);
        const d = { dev, lines, sim, tagCount: Object.keys(tags).length, data };
        drivers.push(d);
        return d;
    }

    const instances = (n, from) => Array.from({ length: n }, (_, i) => (from || 2001) + i);
    const valuesOf = (d) => Object.keys(d.data.tags).map(id => d.dev.getValue(id)).filter(v => v && v.value !== null && v.value !== undefined);

    it('4 devices on one ip:port with 200+ tags each: first-attempt connect, own values for 20 cycles', async function () {
        const ds = [];
        for (let i = 0; i < 4; i++) {
            // object counts differ, so a reply routed to the wrong device would miss objects
            const sim = await startSim({ deviceId: 100 + i, objectCount: 220 + i * 40 });
            ds.push(makeDriver(`dev${i}`, sim, instances(200 + i * 40)));
        }
        await Promise.all(ds.map(d => d.dev.connect()));
        assert.equal(hub.openSocketCount(), 1, 'one shared socket');
        for (let cycle = 0; cycle < 20; cycle++) {
            await Promise.all(ds.map(d => d.dev.polling()));
        }
        ds.forEach((d, i) => {
            assert.equal(valuesOf(d).length, d.tagCount, `dev${i} all values`);
            const v = d.dev.getValue(`dev${i}_t2001`);
            assert.equal(v.value, 2001.5);
            assert.ok(d.sim.stats.rpmRequests >= 20, 'batched reads reached the right simulator');
            assert.ok(d.sim.stats.maxResponseApdu <= 1476);
            assert.ok(d.lines.some(l => /first poll objects=/.test(l)), 'first-poll diagnostics');
            assert.ok(!d.lines.some(l => /^error/.test(l)), d.lines.filter(l => /^error/.test(l)).join('\n'));
        });
    });

    it('a device with 400 tags and maxApdu 480 is read completely without exceeding the APDU', async function () {
        const sim = await startSim({ deviceId: 200, objectCount: 401, maxApdu: 480, segmentation: false, rpmMaxObjects: 25 });
        const d = makeDriver('big', sim, instances(400));
        await d.dev.connect();
        await d.dev.polling();
        await d.dev.polling();
        assert.equal(valuesOf(d).length, 400);
        assert.ok(sim.stats.maxRequestApdu <= 480, `request ${sim.stats.maxRequestApdu}`);
        assert.ok(sim.stats.maxResponseApdu <= 480, `response ${sim.stats.maxResponseApdu}`);
        assert.ok(d.dev.lastReadTimestamp() > 0);
    });

    it('mixed responses (per-object error, dropped, delayed, malformed, RPM-less) settle and keep good values', async function () {
        let n = 0;
        const simA = await startSim({ deviceId: 300, objectCount: 120, errorObjects: [2005], onRequest: (info) => {
            n++;
            if (n % 7 === 3) return 'drop';
            if (n % 7 === 5) return 'malformed';
            if (n % 7 === 6) return { delay: 200 };
            return undefined;
        } });
        const simB = await startSim({ deviceId: 301, objectCount: 30, rpmSupported: false });
        const a = makeDriver('mixA', simA, instances(110));
        const b = makeDriver('mixB', simB, instances(20));
        await Promise.all([a.dev.connect(), b.dev.connect()]);
        for (let i = 0; i < 4; i++) await Promise.all([a.dev.polling(), b.dev.polling()]);
        const va = valuesOf(a).length;
        assert.ok(va >= 100 && va <= 109, `mixA values ${va}`);
        assert.equal(a.dev.getValue('mixA_t2005'), null, 'error object has no value');
        assert.equal(valuesOf(b).length, 20, 'RPM-less device works through ReadProperty');
        assert.ok(a.lines.some(l => /bacnet: (read|first poll)/.test(l)));
    });

    it('20 stop/start cycles, some during connect: no leaked sockets, no unhandled rejection', async function () {
        const sim = await startSim({ deviceId: 400, objectCount: 20 });
        const d = makeDriver('cycle', sim, instances(10));
        for (let i = 0; i < 20; i++) {
            const p = d.dev.connect().catch(() => 'rejected');
            if (i % 2) await sleep(i % 4 === 1 ? 0 : 5); else await p;
            await d.dev.disconnect();
            await p;
        }
        await hub.whenIdle();
        assert.equal(hub.openSocketCount(), 0);
        await d.dev.connect();
        await d.dev.polling();
        assert.equal(valuesOf(d).length, 10);
    });

    it('one device goes offline and returns: the others keep polling and it recovers', async function () {
        const ds = [];
        for (let i = 0; i < 3; i++) {
            const sim = await startSim({ deviceId: 500 + i, objectCount: 60 });
            ds.push(makeDriver(`off${i}`, sim, instances(50)));
        }
        await Promise.all(ds.map(d => d.dev.connect()));
        await Promise.all(ds.map(d => d.dev.polling()));
        const off = ds[2];
        const port = off.sim.port;
        await off.sim.stop();
        sims.splice(sims.indexOf(off.sim), 1);
        const before = ds.map(d => d.dev.lastReadTimestamp());
        await sleep(5);
        await Promise.all(ds.map(d => d.dev.polling()));
        assert.ok(ds[0].dev.lastReadTimestamp() > before[0]);
        assert.ok(ds[1].dev.lastReadTimestamp() > before[1]);
        assert.equal(off.dev.lastReadTimestamp(), before[2], 'offline device does not advance the timestamp');
        const back = await startSim({ deviceId: 502, objectCount: 60 }, port);
        off.sim = back;
        await off.dev.polling();
        assert.ok(off.dev.lastReadTimestamp() > before[2], 'recovered');
    });

    it('browse during polling completes; tags of an undiscovered device are not polled', async function () {
        const sim = await startSim({ deviceId: 600, objectCount: 150 });
        const d = makeDriver('browse', sim, instances(100), { foreignTags: [[999, 2001]] });
        await d.dev.connect();
        const [list] = await Promise.all([d.dev.browse({ id: 600 }), d.dev.polling()]);
        assert.equal(list.length, 149);
        assert.equal(list[0].name, 'AI_0_2001');
        assert.equal(valuesOf(d).length, 100);
        assert.ok(d.lines.some(l => /unknown-device/.test(l) && /999/.test(l)), 'undiscovered device logged');
        const top = await d.dev.browse();
        assert.equal(top.length, 1);
    });
});
