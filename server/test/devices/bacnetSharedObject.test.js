'use strict';

// Several Tags of one FUXA device that use the same BACnet object.

const assert = require('node:assert/strict');
const EventEmitter = require('node:events');
const Module = require('node:module');
const sinon = require('sinon');
const utils = require('../../runtime/utils');

const DEVICE = '123', OTHER = '124';

describe('BACnet tags sharing one object', function () {
    let sandbox, client, driver, filename, devices, present, requested, writes;

    beforeEach(function () {
        sandbox = sinon.createSandbox();
        devices = []; requested = []; writes = [];
        present = { '2-7': 50, '2-8': 8, '5-9': 1 };
        client = new EventEmitter();
        client.close = () => {};
        client.whoIs = () => [DEVICE, OTHER].forEach((id, i) => client.emit('iAm', {
            payload: { deviceId: Number(id) }, header: { sender: { address: `127.0.0.${i + 2}` } }
        }));
        client.readPropertyMultiple = (address, list, ...rest) => {
            requested.push(...list.map(o => `${address}/${o.objectId.type}-${o.objectId.instance}`));
            const offset = address === '127.0.0.3' ? 1000 : 0;
            rest.pop()(null, { values: list.map(({ objectId }) => ({
                objectId, values: [{ id: 85, value: [{ type: 4, value: present[`${objectId.type}-${objectId.instance}`] + offset }] }]
            })) });
        };
        client.writeProperty = (address, obj, prop, values, options, cb) => {
            writes.push([address, `${obj.type}-${obj.instance}`, values[0].value]);
            cb(null);
        };
        function FakeBacnet() { return client; }
        FakeBacnet.enum = {
            ApplicationTag: { NULL: 0, REAL: 4, ENUMERATED: 9 },
            ObjectType: { ANALOG_INPUT: 0, ANALOG_OUTPUT: 1, ANALOG_VALUE: 2, BINARY_INPUT: 3, BINARY_OUTPUT: 4, BINARY_VALUE: 5 },
            PropertyIdentifier: { PRESENT_VALUE: 85 }
        };
        filename = require.resolve('../../runtime/devices/bacnet');
        delete require.cache[filename];
        const originalLoad = Module._load;
        sandbox.stub(Module, '_load').callsFake(function (request, parent) {
            if (request === 'node-bacnet' && parent.filename === filename) return FakeBacnet;
            return originalLoad.apply(this, arguments);
        });
        sandbox.stub(utils, 'getNetworkInterfaces').returns(['127.0.0.1']);
        driver = require(filename);
    });
    afterEach(async function () {
        try { for (const d of devices) await d.disconnect(); }
        finally {
            sandbox.restore();
            delete require.cache[filename];
        }
    });

    function project(tags) {
        const data = { id: 'dev', name: 'dev', property: { address: '127.0.0.1' }, tags: {} };
        for (const id of Object.keys(tags)) data.tags[id] = Object.assign({ id, name: id, type: 'number', memaddress: DEVICE }, tags[id]);
        return data;
    }

    async function start(tags) {
        const lines = [], events = new EventEmitter(), emitted = [], saved = [];
        const logger = {};
        for (const k of ['info', 'warn', 'error', 'debug']) logger[k] = (m) => lines.push(`${k}: ${m}`);
        events.on('device-value:changed', (e) => {
            emitted.push(Object.fromEntries(Object.values(e.values).map(v => [v.id, v.value])));
        });
        const data = project(tags);
        const dev = driver.create(data, logger, events);
        devices.push(dev);
        dev.load(data);
        dev.bindAddDaq((t) => saved.push(...Object.values(t).map(v => [v.id, v.value])));
        await dev.connect();
        return { dev, lines, emitted, saved };
    }

    const scale = { mode: 'linear', rawLow: 0, rawHigh: 100, scaledLow: 0, scaledHigh: 10 };

    it('every tag gets the value with its own scaling, the object is read once', async function () {
        const { dev, emitted } = await start({
            raw: { address: '2-7' }, scaled: { address: '2-7', scale }, third: { address: '2-7' }, single: { address: '2-8' }
        });
        await dev.polling();
        assert.deepEqual(requested, ['127.0.0.2/2-7', '127.0.0.2/2-8']);
        assert.deepEqual(emitted.at(-1), { raw: 50, scaled: 5, third: 50, single: 8 });
        assert.equal(dev.getValue('raw').value, 50);
        assert.equal(dev.getValue('scaled').value, 5);
    });

    it('the deadband of one tag does not affect the others', async function () {
        const { dev, emitted } = await start({
            wide: { address: '2-7', deadband: { value: 10 } }, narrow: { address: '2-7', deadband: { value: 1 } }, none: { address: '2-7' }
        });
        await dev.polling();
        present['2-7'] = 50.5;
        await dev.polling();
        assert.deepEqual(emitted.at(-1), { wide: 50, narrow: 50, none: 50.5 });
        present['2-7'] = 55;
        await dev.polling();
        assert.deepEqual(emitted.at(-1), { wide: 50, narrow: 55, none: 55 });
        present['2-7'] = 70;
        await dev.polling();
        assert.deepEqual(emitted.at(-1), { wide: 70, narrow: 70, none: 70 });
    });

    it('DAQ follows the settings of each tag', async function () {
        const { dev, saved } = await start({
            onChange: { address: '2-7', daq: { enabled: true, changed: true, interval: 60 } },
            scaledOnChange: { address: '2-7', scale, daq: { enabled: true, changed: true, interval: 60 } },
            byInterval: { address: '2-7', daq: { enabled: true, changed: false, interval: 60 } },
            off: { address: '2-7', daq: { enabled: false } }
        });
        await dev.polling();
        assert.deepEqual(saved, [['onChange', 50], ['scaledOnChange', 5], ['byInterval', 50]]);
        await dev.polling();            // starts the interval of the 'changed' tags
        saved.length = 0;
        await dev.polling();
        assert.deepEqual(saved, []);
        present['2-7'] = 60;
        await dev.polling();
        assert.deepEqual(saved, [['onChange', 60], ['scaledOnChange', 6]]);
    });

    it('the same object id on two BACnet devices is not mixed up', async function () {
        const { dev, emitted } = await start({
            a1: { address: '2-7' }, a2: { address: '2-7' },
            b1: { address: '2-7', memaddress: OTHER }, b2: { address: '2-7', memaddress: OTHER }
        });
        await dev.polling();
        assert.deepEqual(requested.sort(), ['127.0.0.2/2-7', '127.0.0.3/2-7']);
        assert.deepEqual(emitted.at(-1), { a1: 50, a2: 50, b1: 1050, b2: 1050 });
    });

    it('differently written addresses of one object are one object', async function () {
        const { dev, emitted } = await start({ plain: { address: '2-7' }, padded: { address: ' 2-007 ' } });
        await dev.polling();
        assert.deepEqual(requested, ['127.0.0.2/2-7']);
        assert.deepEqual(emitted.at(-1), { plain: 50, padded: 50 });
    });

    it('a write uses the scaling of the written tag, all tags get the new value', async function () {
        const { dev, emitted } = await start({ raw: { address: '2-7' }, scaled: { address: '2-7', scale } });
        assert.equal(await dev.setValue('raw', 42), true);
        assert.equal(await dev.setValue('scaled', 4), true);
        assert.deepEqual(writes, [['127.0.0.2', '2-7', 42], ['127.0.0.2', '2-7', 40]]);
        present['2-7'] = 40;
        await dev.polling();
        assert.deepEqual(emitted.at(-1), { raw: 40, scaled: 4 });
    });

    it('the log counts tags and objects separately', async function () {
        const { dev, lines } = await start({ a: { address: '2-7' }, b: { address: '2-7' }, c: { address: '2-8' } });
        await dev.polling();
        const all = lines.join('\n');
        assert.match(all, /tags per device 123:3\(2 objects\)/);
        assert.match(all, /first poll objects=2 .*values=2 tags=3 errors=0/);
    });

    it('a tag with an invalid address is ignored and does not stop the others', async function () {
        const { dev, lines, emitted } = await start({
            missing: { address: undefined }, text: { address: 'abc' }, good: { address: '2-7' }, last: { address: '2-8', memaddress: OTHER }
        });
        await dev.polling();
        assert.deepEqual(emitted.at(-1), { good: 50, last: 1008 });
        assert.equal(lines.filter(l => /^warn: .*invalid address/.test(l)).length >= 2, true);
        assert.equal(await dev.setValue('text', 1), false);
        assert.deepEqual(writes, []);
    });

    it('after a reload removed tags are not emitted and a moved tag starts clean', async function () {
        const { dev, emitted } = await start({ gone: { address: '2-8' }, moved: { address: '5-9', deadband: { value: 100 } }, kept: { address: '2-7' } });
        await dev.polling();
        dev.load(project({ moved: { address: '2-8', deadband: { value: 100 } }, kept: { address: '2-7' } }));
        await dev.polling();
        assert.deepEqual(emitted.at(-1), { moved: 8, kept: 50 });
        assert.equal(dev.getValue('gone'), null);
    });
});
