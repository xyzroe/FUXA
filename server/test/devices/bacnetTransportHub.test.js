'use strict';

const assert = require('node:assert/strict');
const dgram = require('node:dgram');
const hub = require('../../runtime/devices/bacnet/transport-hub');
const seg = require('../../runtime/devices/bacnet/segmentation');
const { BacnetDeviceSimulator } = require('../helpers/bacnetDeviceSimulator');

let Bacnet = null;
try { Bacnet = require('node-bacnet'); } catch { /* optional dependency */ }

const { apduOffset, inspect, normalizePeer, forwardedFrom } = hub._internals;
const sleep = (ms) => new Promise(r => setTimeout(r, ms));
const quietLogger = () => { const l = { lines: [] }; for (const k of ['info', 'warn', 'error', 'debug']) l[k] = (m) => l.lines.push(`${k}: ${m}`); return l; };

describe('BACnet transport hub: frame parsing', function () {
    it('finds the APDU behind plain, forwarded and routed NPDU headers', function () {
        assert.equal(apduOffset(Buffer.from('810a000a0100' + '30051234', 'hex')), 6);
        assert.equal(apduOffset(Buffer.from('81040010c0a80105bac0' + '0100' + '3005', 'hex')), 12);
        // SNET 5, SLEN 1, SADR 7
        assert.equal(apduOffset(Buffer.from('810a000d0108' + '00050107' + '3005', 'hex')), 10);
        // DNET + SNET + hop count
        assert.equal(apduOffset(Buffer.from('810a00120128' + '00020109' + '00050107' + 'ff' + '3005', 'hex')), 15);
        assert.equal(forwardedFrom(Buffer.from('81040010c0a80105bac00100', 'hex')), '192.168.1.5');
        assert.equal(forwardedFrom(Buffer.from('81040010c0a80105bac10100', 'hex')), '192.168.1.5:47809');
    });

    it('rejects truncated and non-APDU frames without throwing', function () {
        for (const hex of ['', '81', '810a0004', '810a00060100', '810a0006018004', '810a000701200002', 'deadbeefdeadbeef', '81ff00080100300a']) {
            assert.equal(apduOffset(Buffer.from(hex, 'hex')), -1, hex);
            assert.equal(inspect(Buffer.from(hex, 'hex')), null, hex);
        }
        assert.equal(apduOffset(null), -1);
    });

    it('decodes invoke id and segmentation flags', function () {
        assert.deepEqual(inspect(Buffer.from('810a000a010000052a0c', 'hex')), { type: 0, invokeId: 0x2a, segmented: false, moreFollows: false });
        assert.deepEqual(inspect(Buffer.from('810a000a01003c2a000c', 'hex')), { type: 3, invokeId: 0x2a, segmented: true, moreFollows: true });
        assert.deepEqual(inspect(Buffer.from('810a00090100702a05', 'hex')).invokeId, 0x2a);
        assert.equal(normalizePeer('10.0.0.1:47808'), '10.0.0.1');
        assert.equal(normalizePeer({ address: '10.0.0.1:47809' }), '10.0.0.1:47809');
    });
});

(Bacnet ? describe : describe.skip)('BACnet transport hub: shared socket', function () {
    this.timeout(60000);
    const PORT = 47990 + Math.floor(Math.random() * 8);
    let sims = [];
    let clients = [];

    function newClient(logger) {
        const transport = hub.acquire({ interface: '127.0.0.1', port: PORT, broadcastAddress: '127.0.0.255', logger: logger || quietLogger() });
        const client = new Bacnet({ transport, apduTimeout: 3000 });
        hub.attach(client, transport);
        seg.patchSegmentation(client);
        client.on('error', () => { /* counted by the hub */ });
        clients.push(client);
        return client;
    }
    const read = (c, port, obj, prop) => new Promise(r =>
        c.readProperty(`127.0.0.1:${port}`, obj, prop, (err, v) => r(err ? { err: err.message } : v.values)));
    const waitListening = (c) => new Promise(r => c.once('listening', r));

    afterEach(async function () {
        for (const c of clients) { try { c.close(); } catch { /* ignore */ } }
        clients = [];
        await Promise.all(sims.map(s => s.stop()));
        sims = [];
        await sleep(20);
        await hub.whenIdle();
        assert.equal(hub.openSocketCount(), 0, 'no socket left open');
    });

    async function startSims(n, objectCount) {
        for (let i = 0; i < n; i++) {
            const s = new BacnetDeviceSimulator({ deviceId: 100 + i, objectCount });
            await s.start();
            sims.push(s);
        }
    }

    it('4 clients and 4 devices on one port read their own data for 20 rounds (incl. segmented lists)', async function () {
        await startSims(4, 300);
        const cs = [];
        for (let i = 0; i < 4; i++) {
            const c = newClient();
            if (i === 0) await waitListening(c); else await waitListening(c); // late clients still get 'listening'
            cs.push(c);
        }
        assert.equal(hub.openSocketCount(), 1);
        let ok = 0;
        for (let round = 0; round < 20; round++) {
            await Promise.all(cs.map(async (c, i) => {
                const id = 100 + i, port = sims[i].port;
                const [name, list] = await Promise.all([read(c, port, { type: 8, instance: id }, 77), read(c, port, { type: 8, instance: id }, 76)]);
                assert.ok(!name.err, name.err);
                assert.ok(!list.err, list.err);
                assert.equal(name[0].value, `AI_8_${id}`);
                assert.equal(list.length, 300);
                assert.equal(list[0].value.instance, id);
                ok++;
            }));
        }
        assert.equal(ok, 80);
    });

    it('ignores a reply from the wrong peer even with a valid invoke id', async function () {
        await startSims(1, 10);
        const c = newClient();
        await waitListening(c);
        // the device delays: a rogue peer answers first with the same invoke id
        const rogue = dgram.createSocket('udp4');
        await new Promise(r => rogue.bind(0, '127.0.0.1', r));
        const sock = dgram.createSocket('udp4');
        const realSend = sims[0].sock.send.bind(sims[0].sock);
        sims[0].sock.send = (...a) => setTimeout(() => realSend(...a), 150);
        const origGet = c._getInvokeId;
        let used = -1;
        c._getInvokeId = () => (used = origGet());
        const p = read(c, sims[0].port, { type: 8, instance: 100 }, 77);
        await sleep(30);
        // forged SimpleACK-like ComplexACK carrying a different name
        const fake = Buffer.from('810a0000' + '0100' + '30' + used.toString(16).padStart(2, '0') + '0c0c02000064194d3e7503004641' + '4b453f', 'hex');
        fake.writeUInt16BE(fake.length, 2);
        await new Promise(r => rogue.send(fake, PORT, '127.0.0.1', r));
        const v = await p;
        assert.equal(v[0].value, 'AI_8_100');
        assert.ok(hub.getStats()[`127.0.0.1:${PORT}`].unmatched >= 1);
        rogue.close(); sock.close();
    });

    it('two clients talking to the same device never get each other\'s replies', async function () {
        await startSims(1, 200);
        const a = newClient(), b = newClient();
        await Promise.all([waitListening(a), waitListening(b)]);
        const port = sims[0].port;
        for (let round = 0; round < 15; round++) {
            const [n1, l1, n2, l2] = await Promise.all([
                read(a, port, { type: 8, instance: 100 }, 77), read(a, port, { type: 8, instance: 100 }, 76),
                read(b, port, { type: 8, instance: 100 }, 77), read(b, port, { type: 8, instance: 100 }, 76)]);
            for (const x of [n1, l1, n2, l2]) assert.ok(!x.err, x.err);
            assert.equal(n1[0].value, 'AI_8_100');
            assert.equal(n2[0].value, 'AI_8_100');
            assert.equal(l1.length, 200);
            assert.equal(l2.length, 200);
        }
    });

    it('releasing one client keeps the others working', async function () {
        await startSims(2, 20);
        const a = newClient(), b = newClient();
        await Promise.all([waitListening(a), waitListening(b)]);
        a.close();
        clients = clients.filter(c => c !== a);
        await sleep(20);
        assert.equal(hub.openSocketCount(), 1);
        const v = await read(b, sims[1].port, { type: 8, instance: 101 }, 77);
        assert.equal(v[0].value, 'AI_8_101');
        // a new client joins the still-open socket and gets 'listening'
        const c = newClient();
        await waitListening(c);
        assert.equal((await read(c, sims[0].port, { type: 8, instance: 100 }, 77))[0].value, 'AI_8_100');
    });

    it('50 acquire/release cycles leave no open socket', async function () {
        await startSims(1, 5);
        for (let i = 0; i < 50; i++) {
            const c = newClient();
            await waitListening(c);
            if (i % 10 === 0) assert.equal((await read(c, sims[0].port, { type: 8, instance: 100 }, 77))[0].value, 'AI_8_100');
            c.close();
            clients = [];
            await hub.whenIdle();
        }
        assert.equal(hub.openSocketCount(), 0);
        // close without waiting, acquire again immediately: the new bind waits for the old close
        const c1 = newClient();
        await waitListening(c1);
        c1.close();
        clients = [];
        const c2 = newClient();
        await waitListening(c2);
        assert.equal((await read(c2, sims[0].port, { type: 8, instance: 100 }, 77))[0].value, 'AI_8_100');
    });

    it('malformed packets cause no exception and do not disturb reads', async function () {
        await startSims(1, 5);
        const c = newClient();
        await waitListening(c);
        const s = dgram.createSocket('udp4');
        const junk = ['', 'ff', '810a', '810a0004', '810a00060100', '81040008c0a8', '810a000801200002', '810a00080100',
            '810a000901003000', '810a0009010010ff', '810a000a01006001', 'deadbeef'.repeat(100)];
        for (const h of junk) await new Promise(r => s.send(Buffer.from(h, 'hex'), PORT, '127.0.0.1', r));
        // a valid-looking ComplexACK whose body is garbage, addressed to a pending invoke id
        const origGet = c._getInvokeId;
        let used = -1;
        c._getInvokeId = () => (used = origGet());
        const realSend = sims[0].sock.send.bind(sims[0].sock);
        sims[0].sock.send = (...a) => setTimeout(() => realSend(...a), 100);
        const p = read(c, sims[0].port, { type: 8, instance: 100 }, 77);
        await sleep(20);
        const bad = Buffer.from('810a000a0100' + '30' + used.toString(16).padStart(2, '0') + 'ffff', 'hex');
        await new Promise(r => s.send(bad, PORT, '127.0.0.1', r));
        await sleep(50);
        s.close();
        const v = await p;
        assert.equal(v[0].value, 'AI_8_100');
    });

    it('a wildcard and a specific interface on the same port share one socket', async function () {
        const logger = quietLogger();
        const t1 = hub.acquire({ interface: '127.0.0.1', port: PORT, logger });
        const t2 = hub.acquire({ interface: '0.0.0.0', port: PORT, logger });
        const got = Promise.all([new Promise(r => t1.once('listening', r)), new Promise(r => t2.once('listening', r))]);
        t1.open(); t2.open();
        await got;
        assert.equal(hub.openSocketCount(), 1);
        assert.ok(logger.lines.some(l => l.includes('shares the socket')));
        t1.close(); t2.close();
    });

    it('falls back to reuseAddr with an error log when the port is taken', async function () {
        const blocker = dgram.createSocket({ type: 'udp4', reuseAddr: true });
        await new Promise(r => blocker.bind(PORT, '127.0.0.1', r));
        const logger = quietLogger();
        const t = hub.acquire({ interface: '127.0.0.1', port: PORT, logger });
        const res = await new Promise(r => { t.once('listening', () => r('listening')); t.once('error', (e) => r(e.code)); t.open(); });
        assert.ok(logger.lines.some(l => l.startsWith('error:') && l.includes('already in use')), logger.lines.join('\n'));
        if (res === 'listening') assert.ok(logger.lines.some(l => l.startsWith('warn:') && l.includes('reuseAddr')));
        t.close();
        await new Promise(r => blocker.close(r));
    });
});
