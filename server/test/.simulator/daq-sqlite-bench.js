/**
 * Benchmark of the SQLite DAQ storage: main thread lag, saved values, commits, history query.
 *
 *   node test/.simulator/daq-sqlite-bench.js [path of runtime/storage/sqlite] [write|read]
 *
 * To compare with another version pass the path of its storage module. To simulate a slow
 * disk preload fsync-delay.c. Environment: DEVICES, TAGS (per device), POLL_MS, POLLS, HOURS.
 */
'use strict';

const fs = require('fs');
const os = require('os');
const path = require('path');
const sqlite3 = require('sqlite3');

const storage = require(path.resolve(process.argv[2] || path.join(__dirname, '../../runtime/storage/sqlite')));
const mode = process.argv[3] || 'write';
const env = (name, value) => Number(process.env[name] || value);
const DEVICES = env('DEVICES', 4), TAGS = env('TAGS', 107), POLL_MS = env('POLL_MS', 10000), POLLS = env('POLLS', 6), HOURS = env('HOURS', 24);

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
const all = (file, sql) => new Promise((resolve, reject) => {
    const db = new sqlite3.Database(file);
    db.all(sql, (err, rows) => db.close(() => err ? reject(err) : resolve(rows)));
});
const count = { commits: 0, overload: 0, errors: 0 };
for (const [method, pattern] of [['run', /^INSERT/], ['exec', /^COMMIT/]]) {
    const native = sqlite3.Database.prototype[method];
    sqlite3.Database.prototype[method] = function (sql, ...args) {
        if (pattern.test(sql) && path.basename(this.filename).startsWith('daq-data')) count.commits++;
        return native.call(this, sql, ...args);
    };
}
const logger = {
    info() {},
    warn(message) { if (message.includes('overload')) count.overload++; },
    error(message) { count.errors++; if (count.errors < 4) console.error(message); }
};

/** The event loop can't be blocked longer than the gap between the ticks */
function lagMeter() {
    const gaps = [];
    let last = performance.now();
    const timer = setInterval(() => {
        const now = performance.now();
        gaps.push(now - last - 5);
        last = now;
    }, 5);
    return () => {
        clearInterval(timer);
        gaps.push(performance.now() - last - 5);
        return { maxLagMs: Math.round(Math.max(...gaps)), blockedMs: Math.round(gaps.filter(gap => gap > 50).reduce((a, b) => a + b, 0)) };
    };
}
const fsyncs = () => process.env.FSYNC_COUNT_FILE ? fs.statSync(process.env.FSYNC_COUNT_FILE).size : undefined;

function createNode(dbDir, device) {
    const node = storage.create({ dbDir, daqTokenizer: 24 }, logger, 'd' + device, null);
    node.setCall(id => ({ id, name: id, type: 'number' }));
    return node;
}
const poll = value => {
    const tags = {};
    for (let i = 0; i < TAGS; i++) tags['t' + i] = { id: 't' + i, value: value + i / 10, daq: { enabled: true } };
    return tags;
};

/** Create the map database, the insert of new tags is not part of the benchmark */
async function createMap(dbDir, device) {
    await new Promise((resolve, reject) => {
        const db = new sqlite3.Database(path.join(dbDir, `daq-map_d${device}.db`));
        db.exec(`CREATE TABLE data (mapid INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT, name TEXT, type TEXT);
            WITH RECURSIVE t(id) AS (SELECT 0 UNION ALL SELECT id + 1 FROM t WHERE id < ${TAGS - 1})
            INSERT INTO data (id, name, type) SELECT 't' || id, 't' || id, 'number' FROM t`, err => db.close(() => err ? reject(err) : resolve()));
    });
}

async function createNodes(dbDir, devices) {
    const nodes = [];
    for (let device = 0; device < devices; device++) {
        await createMap(dbDir, device);
        nodes.push(createNode(dbDir, device));
    }
    while (nodes.some(node => !node.getDaqMap().t0)) {
        await sleep(100);
    }
    await sleep(3000);
    return nodes;
}

async function write(dbDir) {
    const nodes = await createNodes(dbDir, DEVICES);
    count.commits = count.overload = 0;
    const syncs = fsyncs(), stop = lagMeter(), start = Date.now(), t0 = performance.now();
    for (let i = 1; i <= POLLS; i++) {
        nodes.forEach(node => node.addDaqValues(poll(i), 'device', 'device'));
        await sleep(Math.max(0, i * POLL_MS - (performance.now() - t0)));
    }
    // wait until all is written
    let commits = -1, last;
    while (commits !== count.commits || last !== fsyncs()) {
        commits = count.commits;
        last = fsyncs();
        await sleep(3000);
    }
    const lag = stop();
    let saved = 0;
    for (const file of fs.readdirSync(dbDir).filter(name => /^daq-data.*\.db$/.test(name))) {
        saved += (await all(path.join(dbDir, file), `SELECT count(*) AS n FROM data WHERE dt >= ${start}`))[0].n;
    }
    console.log(JSON.stringify({ values: DEVICES * TAGS * POLLS, saved, commits: count.commits, fsyncs: syncs === undefined ? undefined : last - syncs, overload: count.overload, ...lag }));
    nodes.forEach(node => node.close());
}

async function read(dbDir) {
    // HOURS of values every 10 seconds, the last file of a running server
    const end = Date.now(), from = end - HOURS * 3600000;
    const nodes = await createNodes(dbDir, 1);
    const file = path.join(dbDir, fs.readdirSync(dbDir).find(name => /^daq-data.*\.db$/.test(name)));
    await new Promise((resolve, reject) => {
        const db = new sqlite3.Database(file);
        db.exec(`WITH RECURSIVE s(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM s WHERE n < ${HOURS * 360 - 1}),
            t(id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM t WHERE id < ${TAGS})
            INSERT INTO data SELECT ${from} + n * 10000, id, CAST(20 + (n % 50) / 10.0 AS TEXT) FROM s, t`, err => db.close(() => err ? reject(err) : resolve()));
    });
    const stop = lagMeter(), t0 = performance.now();
    let rows = 0;
    const writer = setInterval(() => nodes[0].addDaqValues(poll(1), 'device', 'device'), 1000);
    // 5 parallel requests of 8 hours with 4 tags each, as a view with charts
    await Promise.all(Array.from({ length: 5 }, async (_, request) => {
        for (let i = 0; i < 4; i++) rows += (await nodes[0].getDaqValue('t' + (request * 4 + i), end - 8 * 3600000, end)).length;
    }));
    const ms = Math.round(performance.now() - t0);
    clearInterval(writer);
    const lag = stop();
    console.log(JSON.stringify({ rows, queriesMs: ms, ...lag, fileMB: Math.round(fs.statSync(file).size / 1e6) }));
    nodes[0].close();
}

(async () => {
    const dbDir = fs.mkdtempSync(path.join(os.tmpdir(), 'fuxa-daq-bench-'));
    await (mode === 'read' ? read : write)(dbDir);
    await sleep(500);
    fs.rmSync(dbDir, { recursive: true, force: true });
    process.exit();
})();
