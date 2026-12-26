'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { spawnSync } = require('node:child_process');
const sinon = require('sinon');
const sqlite3 = require('sqlite3');
const storage = require('../../runtime/storage/sqlite');

const HOUR = 3600000;
const execute = (db, sql) => new Promise((resolve, reject) => db.exec(sql, err => err ? reject(err) : resolve()));
const query = (db, sql) => new Promise((resolve, reject) => db.all(sql, (err, rows) => err ? reject(err) : resolve(rows)));
const close = db => new Promise((resolve, reject) => db.close(err => err ? reject(err) : resolve()));

async function until(predicate, description) {
    const deadline = Date.now() + 8000;
    while (!await predicate()) {
        assert.ok(Date.now() < deadline, `Timed out waiting for ${description}`);
        await new Promise(resolve => setTimeout(resolve, 5));
    }
}

describe('DAQ SQLite writer', function () {
    let sandbox, dbDir, nodes, log, statements;

    beforeEach(function () {
        sandbox = sinon.createSandbox();
        dbDir = fs.mkdtempSync(path.join(os.tmpdir(), 'fuxa-daq-writer-'));
        nodes = [];
        log = { info: [], warn: [], error: [] };
        statements = [];
        const nativeExec = sqlite3.Database.prototype.exec;
        sandbox.stub(sqlite3.Database.prototype, 'exec').callsFake(function (sql, callback) {
            if (path.basename(this.filename).startsWith('daq-data_')) statements.push(sql);
            return nativeExec.call(this, sql, callback);
        });
    });
    afterEach(async function () {
        await Promise.all(nodes.map(node => node.close()));
        sandbox.restore();
        fs.rmSync(dbDir, { recursive: true, force: true });
    });

    function create(settings = {}, id = 'dev') {
        const node = storage.create({ dbDir, ...settings }, {
            info: message => log.info.push(message),
            warn: message => log.warn.push(message),
            error: message => log.error.push(message)
        }, id, { setValues() {} });
        node.setCall(tagid => ({ id: tagid, name: tagid, type: 'number' }));
        nodes.push(node);
        return node;
    }
    function values(count, value) {
        const tags = {};
        for (let i = 0; i < count; i++) tags['t' + i] = { id: 't' + i, value, daq: { enabled: true } };
        return tags;
    }
    const commits = () => statements.filter(sql => sql === 'COMMIT').length;
    const files = () => fs.readdirSync(dbDir).filter(file => file.startsWith('daq-data_')).sort();
    const archives = () => {
        try { return fs.readdirSync(path.join(dbDir, 'archive')).sort(); } catch { return []; }
    };
    const read = (node, tag) => node.getDaqValue(tag, 0, Date.now() + HOUR);
    async function saved(node, tag, expected) {
        await until(async () => node.getDaqMap()[tag] && (await read(node, tag)).length >= expected, `${expected} values of ${tag}`);
        return (await read(node, tag)).map(row => row.value);
    }

    it('writes all values of a call in one transaction, with WAL and the index of the history query', async function () {
        const node = create();
        node.addDaqValues(values(426, 1.5), 'device', 'dev');
        assert.deepEqual(await saved(node, 't425', 1), ['1.5'], 'the first value of a new tag is saved too');
        assert.deepEqual(await saved(node, 't0', 1), ['1.5']);
        assert.equal(commits(), 1);
        const db = new sqlite3.Database(path.join(dbDir, files()[0]));
        assert.equal((await query(db, 'PRAGMA journal_mode'))[0].journal_mode, 'wal');
        const plan = await query(db, 'EXPLAIN QUERY PLAN SELECT dt, value FROM data WHERE id = 1 AND dt BETWEEN 1 AND 2 ORDER BY dt, rowid');
        assert.match(plan[0].detail, /COVERING INDEX data_id_dt/);
        await close(db);
    });

    it('does not lose or reorder values added while the database is busy', async function () {
        const node = create();
        node.addDaqValues(values(10, 0), 'device', 'dev');
        await saved(node, 't0', 1);
        // hold the write lock as a slow disk would do
        const blocker = new sqlite3.Database(path.join(dbDir, files()[0]));
        await execute(blocker, 'BEGIN IMMEDIATE');
        const before = commits();
        for (let i = 1; i <= 200; i++) node.addDaqValues(values(10, i), 'device', 'dev');
        await new Promise(resolve => setTimeout(resolve, 100));
        assert.equal((await read(node, 't0')).length, 1, 'reads are possible while the write is pending');
        await execute(blocker, 'COMMIT');
        await close(blocker);
        for (const tag of ['t0', 't9']) {
            assert.deepEqual(await saved(node, tag, 201), Array.from({ length: 201 }, (_, i) => String(i)));
        }
        assert.ok(commits() - before <= 2, 'the queued values are written together');
        assert.deepEqual(log.error, []);
    });

    it('writes the queue before close and a new node of the same device waits for it', async function () {
        const first = create();
        for (let i = 0; i < 50; i++) first.addDaqValues(values(20, i), 'device', 'dev');
        first.close();
        const second = create();
        second.addDaqValues(values(20, 50), 'device', 'dev');
        assert.deepEqual(await saved(second, 't19', 51), Array.from({ length: 51 }, (_, i) => String(i)));
        await second.close();
        assert.deepEqual(log.error, []);
        assert.ok(files().every(file => file.endsWith('.db')), 'no -wal or -shm after close');
    });

    it('reports the values discarded when the queue limit is reached', async function () {
        const node = create({ daqQueueLimit: 100 });
        for (let i = 0; i < 30; i++) node.addDaqValues(values(10, i), 'device', 'dev');
        const result = await saved(node, 't0', 1);
        assert.equal(result.at(-1), '29', 'the newest values are kept');
        assert.ok(log.error.length && log.error.every(message => message.includes('data-lost!')));
    });

    it('splits the database without losing or repeating values, the archive needs no WAL files', async function () {
        const clock = sandbox.stub(Date, 'now');
        const start = new Date(2026, 0, 10, 12).getTime();
        let now = start;
        clock.callsFake(() => now);
        const node = storage.create({ dbDir, daqTokenizer: 24 }, {
            info() {}, warn: message => log.warn.push(message), error: message => log.error.push(message)
        }, 'dev', null);
        nodes.push(node);
        node.setCall(tagid => ({ id: tagid, name: tagid, type: 'number' }));
        const settle = async count => {
            for (let i = 0; i < 500; i++) {
                if (node.getDaqMap().t0 && (await node.getDaqValue('t0', 0, now + HOUR)).length >= count) return;
                await new Promise(resolve => setTimeout(resolve, 5));
            }
            assert.fail('values not saved');
        };
        for (let hour = 0; hour <= 72; hour++) {
            now = start + hour * HOUR + 500;
            node.addDaqValues(values(3, hour), 'device', 'dev');
            await settle(hour + 1);
        }
        const rows = await node.getDaqValue('t0', 0, now + HOUR);
        assert.deepEqual(rows.map(row => row.value), Array.from({ length: 73 }, (_, i) => String(i)));
        assert.deepEqual(rows.map(row => row.dt), Array.from({ length: 73 }, (_, i) => start + i * HOUR + 500));
        // one file per day, not one per hour after the first day
        assert.equal(archives().length, 2, archives().join());
        assert.ok(archives().every(file => file.endsWith('.db')));
        const archive = path.join(dbDir, 'archive', archives()[0]);
        assert.equal(fs.readFileSync(archive)[18], 1, 'rollback journal format');
        assert.deepEqual(log.error, []);
        // the millisecond part of the last value is not in the file name
        const last = start + 25 * HOUR + 500;
        assert.equal((await node.getDaqValue('t0', last, last)).length, 1);
    });

    it('recovers the WAL of a killed process and archives it', async function () {
        const child = spawnSync(process.execPath, ['-e', `
            const storage = require(process.argv[1]);
            const node = storage.create({ dbDir: process.argv[2] }, { info() {}, warn() {}, error: console.error }, 'dev', null);
            node.setCall(id => ({ id, name: id, type: 'number' }));
            node.addDaqValues({ t0: { id: 't0', value: 7, daq: { enabled: true } } }, 'device', 'dev');
            setInterval(async () => {
                if (node.getDaqMap().t0 && (await node.getDaqValue('t0', 0, Date.now())).length) process.kill(process.pid, 'SIGKILL');
            }, 10);
        `, require.resolve('../../runtime/storage/sqlite'), dbDir], { encoding: 'utf8', timeout: 8000 });
        assert.equal(child.signal, 'SIGKILL', child.stderr);
        assert.ok(files().some(file => file.endsWith('-wal')));
        // not in the same second as the killed process
        const old = files().find(file => file.endsWith('.db'));
        for (const file of files()) {
            fs.renameSync(path.join(dbDir, file), path.join(dbDir, file.replace(/_\d{14}/, '_20260101000000')));
        }
        assert.ok(old);
        const node = create();
        await until(() => archives().length === 1, 'archive');
        assert.deepEqual(await saved(node, 't0', 1), ['7']);
        assert.equal(files().filter(file => file.includes('_20260101000000')).length, 0);
        assert.deepEqual(log.error, []);
    });

    it('does not touch the open database of a device with a similar id', async function () {
        const other = create({}, 'a_b');
        other.addDaqValues(values(1, 1), 'device', 'a_b');
        await saved(other, 't0', 1);
        const node = create({}, 'a');
        node.addDaqValues(values(1, 2), 'device', 'a');
        assert.deepEqual(await saved(node, 't0', 1), ['2']);
        assert.deepEqual(archives(), []);
        assert.deepEqual(await saved(other, 't0', 1), ['1']);
    });

    for (const daqTokenizer of [0, 24]) {
        it(`reads and extends files of previous versions, daqTokenizer ${daqTokenizer}`, async function () {
            const dt = new Date(2026, 0, 1, 12).getTime();
            const map = new sqlite3.Database(path.join(dbDir, 'daq-map_dev.db'));
            await execute(map, "CREATE TABLE data (mapid INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT, name TEXT, type TEXT); INSERT INTO data VALUES (5, 't0', 't0', 'number')");
            await close(map);
            const create1 = async (file, value) => {
                const db = new sqlite3.Database(file);
                await execute(db, `CREATE TABLE data (dt INTEGER, id INTEGER, value TEXT); INSERT INTO data VALUES (${dt + value}, 5, '${value}')`);
                await close(db);
            };
            fs.mkdirSync(path.join(dbDir, 'archive'));
            await create1(path.join(dbDir, 'archive', 'daq-data_dev_20260101110000_20260101120000.db'), 1);
            await create1(path.join(dbDir, `daq-data_dev_${daqTokenizer ? '20260101120000' : ''}.db`), 2);
            const node = create({ daqTokenizer });
            await until(() => log.info.some(message => message.includes('load-map')), 'map');
            await until(() => !daqTokenizer || archives().length === 2, 'archive of the previous file');
            node.addDaqValues(values(1, 3), 'device', 'dev');
            assert.deepEqual(await saved(node, 't0', 3), ['1', '2', '3']);
            assert.deepEqual(log.error, []);
        });
    }

    it('removes only archives with all values older than the retention', async function () {
        fs.mkdirSync(path.join(dbDir, 'archive'));
        const names = ['daq-data_dev_20260101000000_20260102000000.db', 'daq-data_dev_20260102000000_20260103000000.db', 'daq-data_dev_20260103000000_20260104000000.db'];
        names.forEach(name => fs.writeFileSync(path.join(dbDir, 'archive', name), ''));
        const removed = [];
        await storage.checkRetention(new Date(2026, 0, 2, 12), dbDir, file => removed.push(file), assert.fail);
        assert.deepEqual(removed, [names[0]]);
        assert.deepEqual(archives(), names.slice(1));
    });
});
