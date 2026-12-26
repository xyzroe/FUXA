/**
 * Promise helpers for node-sqlite3 and small concurrency primitives.
 *
 * node-sqlite3 runs open/exec/step in the libuv thread pool, but sqlite3_finalize() on the
 * main thread. It needs the connection mutex, so finalizing a statement while another
 * operation of the SAME connection is running in a worker blocks the whole event loop until
 * that operation (e.g. a commit waiting for fsync) is done.
 * Rule for the storages: never run two operations at the same time on one connection.
 */

'use strict';

const sqlite3 = require('sqlite3').verbose();

function open(file, mode) {
    return new Promise((resolve, reject) => {
        const db = new sqlite3.Database(file, mode || (sqlite3.OPEN_READWRITE | sqlite3.OPEN_CREATE),
            err => err ? reject(err) : resolve(db));
    });
}

/** Runs completely in a worker thread (no statement to finalize), use it for BEGIN/COMMIT */
function exec(db, sql) {
    return new Promise((resolve, reject) => db.exec(sql, err => err ? reject(err) : resolve()));
}

function get(db, sql, params = []) {
    return new Promise((resolve, reject) => db.get(sql, params, (err, row) => err ? reject(err) : resolve(row)));
}

function all(db, sql, params = []) {
    return new Promise((resolve, reject) => db.all(sql, params, (err, rows) => err ? reject(err) : resolve(rows)));
}

function prepare(db, sql) {
    return new Promise((resolve, reject) => {
        const stmt = db.prepare(sql, err => err ? reject(err) : resolve(stmt));
    });
}

/**
 * Execute the prepared statement for each list of parameters, in order.
 * @returns array with an entry per row: { error } or { lastID }
 */
function runEach(stmt, rows) {
    return new Promise(resolve => {
        const results = new Array(rows.length);
        let left = rows.length;
        if (!left) {
            return resolve(results);
        }
        rows.forEach((params, index) => {
            stmt.run(params, function (err) {
                results[index] = err ? { error: err } : { lastID: this.lastID };
                if (--left === 0) {
                    resolve(results);
                }
            });
        });
    });
}

function finalize(stmt) {
    return new Promise(resolve => stmt.finalize(() => resolve()));
}

function close(db) {
    return new Promise((resolve, reject) => db.close(err => err ? reject(err) : resolve()));
}

/**
 * Write-ahead log: a commit appends to the -wal file and with synchronous=NORMAL only the
 * checkpoint calls fsync. After a power loss the last commits can be missing, the database
 * stays consistent. File systems without WAL support keep the rollback journal and full sync.
 * @returns the journal mode in use
 */
async function setFastJournal(db) {
    db.configure('busyTimeout', 5000);
    const row = await get(db, 'PRAGMA journal_mode = WAL');
    const mode = row && row.journal_mode;
    await exec(db, `PRAGMA synchronous = ${mode === 'wal' ? 'NORMAL' : 'FULL'}`);
    return mode;
}

/** Execute max. 'limit' tasks at the same time, the others wait in order (1 = mutex) */
function createLimiter(limit) {
    const waiting = [];
    let running = 0;
    const next = () => {
        if (running >= limit || !waiting.length) {
            return;
        }
        running++;
        const { task, resolve, reject } = waiting.shift();
        Promise.resolve().then(task).then(resolve, reject).finally(() => {
            running--;
            next();
        });
    };
    return task => new Promise((resolve, reject) => {
        waiting.push({ task, resolve, reject });
        next();
    });
}

module.exports = {
    OPEN_READONLY: sqlite3.OPEN_READONLY,
    OPEN_READWRITE: sqlite3.OPEN_READWRITE,
    open, exec, get, all, prepare, runEach, finalize, close, setFastJournal, createLimiter
};
