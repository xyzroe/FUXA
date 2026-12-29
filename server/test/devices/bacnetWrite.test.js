'use strict';

// End-to-end writes: the full FUXA BACnet driver against the UDP simulator (no real controller).

const assert = require('node:assert/strict');
const EventEmitter = require('node:events');
const sinon = require('sinon');
const utils = require('../../runtime/utils');
const hub = require('../../runtime/devices/bacnet/transport-hub');
const { BacnetDeviceSimulator } = require('../helpers/bacnetDeviceSimulator');

let Bacnet = null;
try { Bacnet = require('node-bacnet'); } catch { /* optional dependency */ }

const sleep = (ms) => new Promise(r => setTimeout(r, ms));
const PORT = 47960 + Math.floor(Math.random() * 30);

(Bacnet ? describe : describe.skip)('BACnet write (simulator)', function () {
    this.timeout(30000);
    let sandbox, sim, d;

    beforeEach(async () => {
        sandbox = sinon.createSandbox();
        sandbox.stub(utils, 'getNetworkInterfaces').returns(['127.0.0.1']);
        sim = new BacnetDeviceSimulator({ deviceId: 300, objectCount: 4, writeErrors: { 66: [2, 40] } });
        await sim.start();
        delete require.cache[require.resolve('../../runtime/devices/bacnet')];
        const driver = require('../../runtime/devices/bacnet');
        const lines = [], logger = {}, events = new EventEmitter(), emitted = [];
        for (const k of ['info', 'warn', 'error', 'debug']) logger[k] = (m) => lines.push(`${k}: ${m}`);
        events.on('device-value:changed', (e) => emitted.push(e));
        const tag = (id, address, options) => ({ id, name: id, address, memaddress: '300', type: 'number', options });
        const tags = {
            ao: tag('ao', '1-11'), av: tag('av', '2-12'), bv: tag('bv', '5-13'), msv: tag('msv', '19-14'),
            avPrio: tag('avPrio', '2-15', { priority: 8 }), avBadPrio: tag('avBadPrio', '2-16', { priority: 17 }),
            ai: tag('ai', '0-17'), refused: tag('refused', '2-66')
        };
        const data = { id: 'w', name: 'w', tags, property: { address: `127.0.0.1:${PORT}`, broadcastAddress: `127.0.0.1:${sim.port}`, adpuTimeout: 800 } };
        const dev = driver.create(data, logger, events, { require: () => Bacnet }, {});
        dev.load(data);
        await dev.connect();
        d = { dev, lines, emitted };
    });

    afterEach(async () => {
        try { await d.dev.disconnect(); } catch { /* ignore */ }
        await sim.stop();
        await sleep(30);
        await hub.whenIdle();
        sandbox.restore();
    });

    const lastWrite = () => sim.writes[sim.writes.length - 1];
    const waitValue = async (id, expected) => {
        for (let i = 0; i < 100; i++) {
            const v = d.dev.getValue(id);
            if (v && v.value === expected) return;
            await sleep(20);
        }
        assert.fail(`${id} not refreshed to ${expected}: ${JSON.stringify(d.dev.getValue(id))}`);
    };

    it('writes AO and AV as REAL at priority 16 and reads the value back', async () => {
        assert.equal(await d.dev.setValue('ao', 21.5), true);
        assert.deepEqual(lastWrite(), { objType: 1, instance: 11, prop: 85, tag: 4, value: 21.5, priority: 16 });
        await waitValue('ao', 21.5);
        assert.equal(await d.dev.setValue('av', '3'), true);
        assert.deepEqual(lastWrite(), { objType: 2, instance: 12, prop: 85, tag: 4, value: 3, priority: 16 });
        await waitValue('av', 3);
        assert.equal(d.dev.getWriteError('av'), null);
    });

    it('writes MSV as UNSIGNED (the strict device refuses ENUMERATED)', async () => {
        assert.equal(await d.dev.setValue('msv', 3), true);
        assert.deepEqual(lastWrite(), { objType: 19, instance: 14, prop: 85, tag: 2, value: 3, priority: 16 });
        await waitValue('msv', 3);
    });

    it('writes BV as ENUMERATED', async () => {
        assert.equal(await d.dev.setValue('bv', true), true);
        assert.deepEqual(lastWrite(), { objType: 5, instance: 13, prop: 85, tag: 9, value: 1, priority: 16 });
        await waitValue('bv', 1);
    });

    it('uses the priority of the tag', async () => {
        assert.equal(await d.dev.setValue('avPrio', 1.5), true);
        assert.equal(lastWrite().priority, 8);
    });

    for (const empty of [null, '', '  ']) {
        it(`relinquishes with NULL for ${JSON.stringify(empty)}`, async () => {
            await d.dev.setValue('av', 5);
            assert.equal(await d.dev.setValue('av', empty), true);
            assert.deepEqual(lastWrite(), { objType: 2, instance: 12, prop: 85, tag: 0, value: null, priority: 16 });
            await waitValue('av', 0);   // relinquish default
        });
    }

    it('returns the BACnet error of the device to the caller', async () => {
        assert.equal(await d.dev.setValue('refused', 1), false);
        assert.equal(sim.writes.length, 1);
        assert.match(d.dev.getWriteError('refused'), /WRITE_ACCESS_DENIED/i);
        assert.ok(d.lines.some(l => /^error: .*WRITE_ACCESS_DENIED/i.test(l)));
    });

    for (const [id, value, re] of [
        ['av', 'abc', /invalid analog value/], ['av', NaN, /invalid analog value/],
        ['msv', 0, /multi-state/], ['msv', 1.5, /multi-state/], ['bv', 2, /invalid binary/],
        ['ai', null, /only allowed for commandable/], ['avBadPrio', 1, /priority/]
    ]) {
        it(`rejects ${id}=${String(value)} without sending a request`, async () => {
            assert.equal(await d.dev.setValue(id, value), false);
            assert.equal(sim.writes.length, 0);
            assert.match(d.dev.getWriteError(id), re);
        });
    }
});
