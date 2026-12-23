'use strict';

const assert = require('node:assert/strict');
const EventEmitter = require('node:events');
const sinon = require('sinon');
const seg = require('../../runtime/devices/bacnet/segmentation');
const { BacnetDeviceSimulator } = require('../helpers/bacnetDeviceSimulator');

let Bacnet = null;
try { Bacnet = require('node-bacnet'); } catch { /* optional dependency */ }

describe('BACnet segmentation helpers', function () {
    it('limits concurrent tasks per key and keeps keys independent', async function () {
        const run = seg.createKeyedLimiter(2);
        let active = { a: 0, b: 0 }, peak = { a: 0, b: 0 };
        const task = (k) => run(k, async () => {
            active[k]++; peak[k] = Math.max(peak[k], active[k]);
            await new Promise(r => setTimeout(r, 5));
            active[k]--; return k;
        });
        const res = await Promise.all([...Array(6)].map(() => task('a')).concat([...Array(6)].map(() => task('b'))));
        assert.equal(res.length, 12);
        assert.equal(peak.a, 2);
        assert.equal(peak.b, 2);
    });

    it('propagates rejections through the limiter without blocking the queue', async function () {
        const run = seg.createKeyedLimiter(1);
        await assert.rejects(run('x', () => Promise.reject(new Error('boom'))), /boom/);
        assert.equal(await run('x', () => 7), 7);
    });

    it('retries aborts/timeouts with backoff but not segmentation-not-supported', async function () {
        let n = 0;
        assert.equal(await seg.withRetry(async () => { if (++n < 3) throw new Error('BacnetAbort - Reason:2'); return 'ok'; }, 3, 1), 'ok');
        assert.equal(n, 3);
        n = 0;
        await assert.rejects(seg.withRetry(async () => { n++; throw new Error('BacnetAbort - Reason:4'); }, 3, 1));
        assert.equal(n, 1);
        n = 0;
        await assert.rejects(seg.withRetry(async () => { n++; throw new Error('ERR_TIMEOUT'); }, 2, 1));
        assert.equal(n, 2);
    });

    it('does not patch clients without node-bacnet internals', function () {
        assert.equal(seg.patchSegmentation(new EventEmitter()), false);
        assert.equal(seg.patchSegmentation(null), false);
    });

    it('acks ComplexACK segments as client, per transaction, and reassembles interleaved responses', function () {
        const acks = [], handled = [];
        const client = {
            _processSegment: sinon.spy(),
            _segmentAckResponse: (rcv, neg, server, id, seq, win) => acks.push({ rcv, neg, server, id, seq, win }),
            _handlePdu: (buf, off, len, header) => handled.push({ buf: Buffer.from(buf.slice(off, off + len)), header })
        };
        assert.equal(seg.patchSegmentation(client), true);
        const mk = (addr, id, seqNo, more, data) => ({
            msg: { type: 0x38 | (more ? 0x04 : 0), invokeId: id, sequencenumber: seqNo, proposedWindowNumber: 2, service: 12,
                header: { sender: { address: addr }, apduType: 0x38 } },
            buf: Buffer.from(data)
        });
        const feed = (p) => client._processSegment(p.msg, true, p.buf, 0, p.buf.length);
        feed(mk('10.0.0.1', 5, 0, true, 'A0'));
        feed(mk('10.0.0.2', 5, 0, true, 'B0'));   // same invokeId, other device
        feed(mk('10.0.0.1', 5, 1, true, 'A1'));
        feed(mk('10.0.0.2', 5, 1, false, 'B1'));
        feed(mk('10.0.0.1', 5, 3, true, 'XX'));   // gap -> negative ack
        feed(mk('10.0.0.1', 5, 2, false, 'A2'));
        assert.ok(acks.every(a => a.server === false));
        assert.deepEqual(acks.map(a => [a.rcv.address, a.neg, a.seq]), [
            ['10.0.0.1', false, 0], ['10.0.0.2', false, 0], ['10.0.0.2', false, 1],
            ['10.0.0.1', true, 1], ['10.0.0.1', false, 2]
        ]);
        assert.deepEqual(handled.map(h => h.buf.toString('latin1').slice(3)), ['B0B1', 'A0A1A2']);
        assert.equal(handled[0].buf[0], 0x30);
        assert.equal(handled[0].header.apduType, 0x30);
        assert.equal(client._fuxaSegmentStore.size, 0);
    });
});

describe('BACnet segmented object-list against a strict device simulator', function () {
    let sim, client;
    before(function () { if (!Bacnet) this.skip(); });
    afterEach(async function () {
        if (client) client.close();
        if (sim) await sim.stop();
        client = sim = null;
    });

    const read = (address, opts) => new Promise((resolve) => {
        client.readProperty(address, { type: 8, instance: 1234 }, 76, opts || {}, (err, value) => resolve({ err, value }));
    });

    it('reproduces Abort reason 2 with the unpatched node-bacnet client', async function () {
        sim = new BacnetDeviceSimulator({ objectCount: 300, segmentSize: 200, window: 2, ackTimeoutMs: 300 });
        const port = await sim.start(0);
        client = new Bacnet({ interface: '127.0.0.1', port: 47961, broadcastAddress: '127.0.0.1', adpuTimeout: 3000 });
        const { err } = await read(`127.0.0.1:${port}`);
        assert.match(String(err), /BacnetAbort - Reason:2/);
    });

    it('reads a 300-object segmented object-list with the patched client', async function () {
        sim = new BacnetDeviceSimulator({ objectCount: 300, segmentSize: 200, window: 2 });
        const port = await sim.start(0);
        client = new Bacnet({ interface: '127.0.0.1', port: 47962, broadcastAddress: '127.0.0.1', adpuTimeout: 3000 });
        assert.equal(seg.patchSegmentation(client, { timeout: 6000 }), true);
        const results = await Promise.all([read(`127.0.0.1:${port}`), read(`127.0.0.1:${port}`)]);
        for (const { err, value } of results) {
            assert.equal(err, null);
            assert.equal(value.values.length, 300);
            assert.deepEqual(value.values[1].value, { type: 0, instance: 2001 });
        }
        assert.equal(sim.stats.aborts.length, 0);
        assert.equal(sim.stats.serverBitAcks, 0);
    });
});

describe('BACnet driver browse against the device simulator', function () {
    let sim, device;
    before(function () { if (!Bacnet) this.skip(); });
    afterEach(async function () {
        if (device) await device.disconnect();
        if (sim) await sim.stop();
        device = sim = null;
        delete require.cache[require.resolve('../../runtime/devices/bacnet')];
    });

    it('discovers all objects of a big segmented device with limited concurrency', async function () {
        this.timeout(30000);
        sim = new BacnetDeviceSimulator({ deviceId: 1234, objectCount: 120, segmentSize: 200, window: 2, maxConcurrent: 2 });
        try { await sim.start(47964); } catch (e) { this.skip(); }
        const sandbox = sinon.createSandbox();
        sandbox.stub(require('../../runtime/utils'), 'getNetworkInterfaces').returns(['127.0.0.1']);
        sandbox.stub(console, 'log');
        try {
            const driver = require('../../runtime/devices/bacnet');
            const logger = { info: () => {}, warn: sinon.spy(), error: sinon.spy((m) => process.env.BACNET_SIM_DEBUG && process.stderr.write(m + '\n')) };
            device = driver.create({ name: 'sim', property: { address: '127.0.0.1:47963', broadcastAddress: '127.0.0.1:47964' }, tags: {} },
                logger, new EventEmitter());
            assert.ok(device, "driver created");
            await device.connect();
            const objects = await device.browse({ id: 1234 });
            assert.equal(objects.length, 119);
            assert.equal(objects[0].name, 'AI_0_2001');
            assert.ok(objects.every(o => o.name), 'all objects named');
            assert.equal(sim.stats.aborts.length, 0);
            assert.ok(sim.stats.maxInFlight <= 2, `max in flight ${sim.stats.maxInFlight}`);
        } finally {
            sandbox.restore();
        }
    });
});
