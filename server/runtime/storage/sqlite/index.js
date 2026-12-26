/**
 * Module to manage the DAQ node with sqlite (a DaqNode per Device)
 * There are 2 database:
 *      1 to map all Tags/Nodes with map-id, Tag/Node-id, name and type.
 *      2 to save the Tags/Nodes values with timestamp, map-id and value.
 *
 * Writing: the values are queued in memory and written by one writer per node, a batch of
 * values in one transaction. A value leaves the queue only after its transaction is committed.
 * Reading: a separate connection, one query at a time (see sqlite-utils).
 */

'use strict';

const fs = require('fs');
const path = require('path');
const sqlite = require('./sqlite-utils');

const db_daqdata_prefix = 'daq-data_';
const db_daqmap_prefix = 'daq-map_';
const db_daqtoken = 3600000;    // 1 hour
const archive_folder = 'archive';
const sidecars = ['-wal', '-shm', '-journal'];

const maxBatchSize = 5000;              // Values per transaction
const defaultQueueLimit = 250000;       // Values per node hold in memory if the database can't be written
const overloadDelay = 10000;            // Warn if the oldest queued value is waiting longer
const retryDelayMin = 1000;
const retryDelayMax = 30000;

// Errors caused by the value itself, to repeat the insert would fail forever
const valueErrors = ['SQLITE_TOOBIG', 'SQLITE_MISMATCH', 'SQLITE_CONSTRAINT', 'SQLITE_RANGE'];

// Shared by all nodes: libuv has only 4 threads by default (used also by fs and dns),
// a slow disk must not be able to occupy all of them.
const writeLimiter = sqlite.createLimiter(1);
const readLimiter = sqlite.createLimiter(2);

const closingNodes = new Map();         // Nodes that are still writing/closing their files
const archiveLists = new Map();         // Archive directory content

function DaqNode(_settings, _log, _id, _currentStorate) {

    var settings = _settings;               // Application settings
    var logger = _log;                      // Application logger
    var id = _id;                           // Device id
    const currentStorage = _currentStorate  // Database to set the last value (current)
    const queueLimit = settings.daqQueueLimit > 0 ? settings.daqQueueLimit : defaultQueueLimit;
    const nodeKey = path.resolve(settings.dbDir, db_daqdata_prefix + id);

    var initready = false;                  // Initilized flag
    var closed = false;
    var closing = null;                     // Promise of close
    var fncGetTagProp = null;
    var db_daqmap = null;                   // Database of mapped data
    var db_daqdata = null;                  // Database of data, connection to write
    var db_reader = null;                   // Database of data, connection to read
    var boundFile = null;                   // Data file with existing table, ready to read
    var insertStmt = null;                  // Prepared insert of db_daqdata
    var daqTagsMap = {};                    // Mapped db Tags/Nodes
    const tagsToMap = new Map();            // Tags/Nodes with queued values but not mapped yet
    const unknownTags = new Set();

    const queue = [];                       // Values to write { ts, tagid, value }
    var inflight = 0;                       // Values at the begin of the queue, in writing
    var writing = null;                     // Promise of the running writer
    var wakeup = null;                      // To interrupt the delay before retry
    var overloaded = false;
    var discarded = 0;

    // The queries exclude the split of the database, otherwise the values that are moved
    // to the archive would be returned twice or not at all
    const dataLock = sqlite.createLimiter(1);

    // Interval to split Database data
    const tokenInterval = (settings.daqTokenizer === 0) ? 0 : db_daqtoken * (settings.daqTokenizer || 24);
    var daqNextToken = tokenInterval ? Date.now() + tokenInterval : 0;

    // define file database
    var db_daqdata_file = _getDataFile(Date.now());
    var db_daqmap_file = path.join(settings.dbDir, db_daqmap_prefix + id + '.db');

    const initialized = _init();

    /**
     * Write the queued values and close data and map database
     */
    this.close = function () {
        if (!closing) {
            closed = true;
            closing = _close().finally(() => {
                if (closingNodes.get(nodeKey) === closing) {
                    closingNodes.delete(nodeKey);
                }
            });
            closingNodes.set(nodeKey, closing);
        }
        return closing;
    }

    /**
     * Set function callback to get Tag/Node property and return function reference to set value
     */
    this.setCall = function (fncgetprop) {
        fncGetTagProp = fncgetprop;
        return this.addDaqValues;
    }

    /**
     * Add Daq value of Tag/Node
     */
    this.addDaqValue = function (tagid, tagvalue) {
        _enqueue(tagid, tagvalue, Date.now());
        _startWriter();
    }

    /**
     * Add Daq values of Tags/Nodes
     * The values are queued, the writer map the Tags/Nodes and check if the db is to split and to archive
     */
    this.addDaqValues = function (tags, deviceName, deviceId) {
        const dataToRestore = [];
        const ts = Date.now();
        for (const tagid in tags) {
            const tag = tags[tagid];
            if (!tag.daq) {
                continue;
            }
            if (tag.daq.restored) {
                dataToRestore.push({id: tag.id, deviceId: deviceId, value: tag.value});
            }
            if (tag.daq.enabled) {
                _enqueue(tagid, tag.value, ts);
            }
        }
        _startWriter();
        if (initready && dataToRestore.length && currentStorage) {
            currentStorage.setValues(dataToRestore);
        }
    }

    /**
     * Return Tags/Nodes map list
     */
    this.getDaqMap = function () {
        return daqTagsMap;
    }

    /**
     * Return array of timeserie <timestamp, value>
     */
    this.getDaqValue = async function (tagid, fromts, tots) {
        if (!daqTagsMap[tagid]) {
            throw 'tag id ' + tagid + ' not found!';
        }
        const mapid = daqTagsMap[tagid].mapid;
        try {
            return await dataLock(async () => {
                const result = [];
                const append = rows => {
                    for (const row of rows) {
                        result.push(row);
                    }
                };
                for (const file of await _getArchiveFiles(fromts, tots)) {
                    append(await readLimiter(() => _readArchive(file, mapid, fromts, tots)));
                }
                append(await readLimiter(() => _readCurrent(mapid, fromts, tots)));
                return result;
            });
        } catch (err) {
            logger.error(`daqstorage.get-daq-value failed! '${id}' ${err && err.stack || err}`);
            throw err;
        }
    }

    async function _init() {
        // the previous node of the same device (project reload) has to release the files
        await closingNodes.get(nodeKey);
        try {
            if (!fs.existsSync(db_daqmap_file) && fs.existsSync(db_daqdata_file)) {
                // reset daq db, the values can't be assigned without map
                await _removeDBfile(db_daqdata_file);
            }
            await writeLimiter(async () => {
                await _bindMap();
                await _bindData();
            });
        } catch (err) {
            // the writer will try again
            logger.error(`daqstorage.init failed! '${id}' ${err}`);
        }
        if (tokenInterval) {
            await writeLimiter(_archivePendingFiles);
        }
    }

    async function _close() {
        await initialized;
        if (wakeup) {
            wakeup();
        }
        await writing;
        while (queue.length && await _write()) {
            // last chance after an error
        }
        if (queue.length) {
            logger.error(`daqstorage.close '${id}' ${queue.length} values not saved!`);
            queue.length = 0;
        }
        await dataLock(_closeReader);
        await _closeData();
        if (db_daqmap) {
            await sqlite.close(db_daqmap).catch(err => logger.error(`daqstorage.close map failed! '${id}' ${err}`));
            db_daqmap = null;
        }
        logger.info(`daqstorage.closed successful! '${id}'`, true);
    }

    function _enqueue(tagid, value, ts) {
        if (closed) {
            if (!discarded++) {
                logger.warn(`daqstorage.add-daq-values '${id}' is closed, values ignored`);
            }
            return;
        }
        if (!daqTagsMap[tagid] && !tagsToMap.has(tagid)) {
            const prop = fncGetTagProp && fncGetTagProp(tagid);
            if (!prop) {
                if (!unknownTags.has(tagid)) {
                    unknownTags.add(tagid);
                    logger.warn(`daqstorage.add-daq-values '${id}' unknown tag '${tagid}', values ignored`);
                }
                return;
            }
            tagsToMap.set(tagid, prop);
        }
        // the caller can reuse the buffer before the value is written
        queue.push({ ts, tagid, value: Buffer.isBuffer(value) ? Buffer.from(value) : value });
    }

    function _startWriter() {
        if (!queue.length) {
            return;
        }
        if (queue.length > queueLimit) {
            // free some space more, to not move the whole queue at every call
            const count = Math.min(queue.length - inflight, queue.length - queueLimit + Math.floor(queueLimit / 100));
            queue.splice(inflight, count);
            discarded += count;
            logger.error(`daqstorage.data-lost! '${id}' queue limit of ${queueLimit} values reached, ${count} oldest values discarded (${discarded} in total)`);
        }
        if (!overloaded && Date.now() - queue[0].ts > overloadDelay) {
            overloaded = true;
            logger.warn(`daqstorage.data-overload! '${id}' ${queue.length} values queued`);
        }
        if (!writing && !closed) {
            writing = _writer().finally(() => {
                writing = null;
                _startWriter();     // values added in the meantime
            });
        }
    }

    /**
     * Write until the queue is empty, by errors try again with increasing delay
     */
    async function _writer() {
        await initialized;
        let delay = retryDelayMin;
        while (queue.length) {
            if (await _write()) {
                delay = retryDelayMin;
            } else {
                if (closed) {
                    return;
                }
                await new Promise(resolve => {
                    const timer = setTimeout(resolve, delay);
                    wakeup = () => {
                        clearTimeout(timer);
                        resolve();
                    };
                });
                wakeup = null;
                if (closed) {
                    return;
                }
                delay = Math.min(delay * 2, retryDelayMax);
            }
        }
        if (overloaded) {
            overloaded = false;
            logger.info(`daqstorage.data-overload '${id}' finished, all values saved`, true);
        }
    }

    /**
     * Write a batch and split the database if needed
     */
    async function _write() {
        try {
            await writeLimiter(async () => {
                await _bindMap();
                await _bindData();
                const lastts = await _writeBatch();
                // check db tokenizer after inserted
                if (daqNextToken && daqNextToken < lastts) {
                    await _splitData();
                }
            });
            return true;
        } catch (err) {
            logger.error(`daqstorage.add-daq-values failed! '${id}' ${queue.length} values queued to try again: ${err && err.stack || err}`);
            return false;
        }
    }

    async function _writeBatch() {
        const batch = queue.slice(0, maxBatchSize);
        inflight = batch.length;
        try {
            await _mapTags(batch);
            await sqlite.exec(db_daqdata, 'BEGIN IMMEDIATE');
            const results = await sqlite.runEach(insertStmt,
                batch.map(item => [item.ts, daqTagsMap[item.tagid].mapid, item.value]));
            const invalid = [];
            results.forEach((result, index) => {
                if (result.error) {
                    if (!valueErrors.includes(result.error.code)) {
                        throw result.error;
                    }
                    invalid.push(`${batch[index].tagid}: ${result.error}`);
                }
            });
            await sqlite.exec(db_daqdata, 'COMMIT');
            queue.splice(0, batch.length);
            if (invalid.length) {
                logger.error(`daqstorage.add-daq-values '${id}' ${invalid.length} values refused by the database, ${invalid[0]}`);
            }
        } catch (err) {
            // closing the connection roll back the transaction, the next write open it again
            await _closeData();
            throw err;
        } finally {
            inflight = 0;
        }
        return batch.reduce((last, item) => Math.max(last, item.ts), 0);
    }

    /**
     * Insert the new Tags/Nodes of the batch in map database
     */
    async function _mapTags(batch) {
        const tagsid = new Set();
        for (const item of batch) {
            if (!daqTagsMap[item.tagid]) {
                tagsid.add(item.tagid);
            }
        }
        if (!tagsid.size) {
            return;
        }
        const tags = Array.from(tagsid, tagid => ({ tagid, prop: tagsToMap.get(tagid) }));
        let stmt;
        try {
            await sqlite.exec(db_daqmap, 'BEGIN IMMEDIATE');
            stmt = await sqlite.prepare(db_daqmap, 'INSERT INTO data (id, name, type) VALUES (?, ?, ?)');
            const results = await sqlite.runEach(stmt, tags.map(({ tagid, prop }) => [tagid, prop.name, prop.type]));
            const failed = results.find(result => result.error);
            if (failed) {
                throw failed.error;
            }
            await sqlite.finalize(stmt);
            stmt = null;
            await sqlite.exec(db_daqmap, 'COMMIT');
            tags.forEach(({ tagid, prop }, index) => {
                _addTagMap(results[index].lastID, tagid, prop.name);
                tagsToMap.delete(tagid);
            });
            logger.info(`daqstorage.add-daq-values '${id}' ${tags.length} tags added to map`, true);
        } catch (err) {
            if (stmt) {
                await sqlite.finalize(stmt);
            }
            await sqlite.close(db_daqmap).catch(() => {});
            db_daqmap = null;
            throw err;
        }
    }

    /**
     * Bind the map database by create the table if not exist and load the map.
     * It keep the default journal and full sync: it is written only for new Tags/Nodes and
     * a lost mapping would assign the saved values to another Tag/Node.
     */
    async function _bindMap() {
        if (db_daqmap) {
            return;
        }
        const db = await sqlite.open(db_daqmap_file);
        try {
            db.configure('busyTimeout', 5000);
            await sqlite.exec(db, 'CREATE TABLE if not exists data (mapid INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT, name TEXT, type TEXT)');
            logger.info(`daqstorage.connected-to-map '${db_daqmap_file}' database`, true);
            for (const row of await sqlite.all(db, 'SELECT mapid, id, name, type FROM data')) {
                _addTagMap(row.mapid, row.id, row.name);
            }
        } catch (err) {
            await sqlite.close(db).catch(() => {});
            throw err;
        }
        db_daqmap = db;
        initready = !!db_daqdata;
        logger.info(`daqstorage.load-map successful! '${id}'`, true);
    }

    /**
     * Bind the data database by create the table if not exist
     */
    async function _bindData() {
        if (db_daqdata) {
            return;
        }
        const db = await sqlite.open(db_daqdata_file);
        try {
            const journal = await sqlite.setFastJournal(db);
            if (journal !== 'wal') {
                logger.warn(`daqstorage.bind-daq-data '${id}' WAL not supported, journal mode '${journal}'`);
            }
            // every batch write to an index page per Tag/Node
            await sqlite.exec(db, 'PRAGMA cache_size = -8000');
            await sqlite.exec(db, 'CREATE TABLE if not exists data (dt INTEGER, id INTEGER, value TEXT)');
            boundFile = db_daqdata_file;
            try {
                // with the value, otherwise each row has to be read from another page of the table
                await sqlite.exec(db, 'CREATE INDEX if not exists data_id_dt ON data (id, dt, value)');
            } catch (err) {
                logger.warn(`daqstorage.bind-daq-data '${id}' create index failed, history queries will be slow: ${err}`);
            }
            insertStmt = await sqlite.prepare(db, 'INSERT INTO data (dt, id, value) VALUES (?, ?, ?)');
        } catch (err) {
            await sqlite.close(db).catch(() => {});
            throw err;
        }
        db_daqdata = db;
        initready = !!db_daqmap;
        logger.info(`daqstorage.connected-to-data '${db_daqdata_file}' database`, true);
    }

    async function _closeData() {
        const db = db_daqdata;
        const stmt = insertStmt;
        db_daqdata = null;
        insertStmt = null;
        if (stmt) {
            await sqlite.finalize(stmt);
        }
        if (db) {
            await sqlite.close(db).catch(err => logger.error(`daqstorage.close data failed! '${id}' ${err}`));
        }
    }

    async function _closeReader() {
        const db = db_reader;
        db_reader = null;
        if (db) {
            await sqlite.close(db).catch(err => logger.error(`daqstorage.close reader failed! '${id}' ${err}`));
        }
    }

    /**
     * Close the data DB, rename and move it to the archive, open and bind the new db
     */
    async function _splitData() {
        await dataLock(async () => {
            await _closeReader();
            await _closeData();
            const oldfile = db_daqdata_file;
            // values still in queue are older than the new file
            const start = queue.length ? Math.min(Date.now(), queue[0].ts) : Date.now();
            db_daqdata_file = _getDataFile(start);
            daqNextToken = start + tokenInterval;
            if (oldfile !== db_daqdata_file) {
                await _archivePendingFiles();
            }
            await _bindData();
        });
    }

    /**
     * Move the data files that are not in use to the archive: by split, after restart or
     * if it was not possible before
     */
    async function _archivePendingFiles() {
        const current = path.basename(db_daqdata_file);
        let files = [];
        try {
            files = (await fs.promises.readdir(settings.dbDir)).filter(file => _isDataFile(file));
        } catch (err) {
            logger.error(`daqstorage.check-to-archive-db-file error! '${id}' ${err}`);
        }
        for (const file of files) {
            if (file === current) {
                continue;
            }
            const dbfile = path.join(settings.dbDir, file);
            try {
                await _archiveDBfile(dbfile);
            } catch (err) {
                logger.error(`daqstorage.check-to-archive-db-file error! '${dbfile}' ${err}`);
            }
        }
    }

    function _isDataFile(file) {
        // exact device id, 'daq-data_a_' is also the begin of the files of device 'a_b'
        const prefix = db_daqdata_prefix + id + '_';
        return file.startsWith(prefix) && /^(\d{14})?\.db$/.test(file.substring(prefix.length));
    }

    function _getDataFile(ts) {
        const suffix = tokenInterval ? _getDateTimeSuffix(new Date(ts)) : '';
        return path.join(settings.dbDir, db_daqdata_prefix + id + '_' + suffix + '.db');
    }

    /**
     * Move the db file to archive folder.
     * Open the db (after a crash sqlite recover the pending journal or wal), take the last data
     * and rename the file with the start and last data time
     * @param {*} dbfile
     */
    async function _archiveDBfile(dbfile) {
        const db = await sqlite.open(dbfile, sqlite.OPEN_READWRITE);
        let lastrow;
        try {
            db.configure('busyTimeout', 5000);
            await sqlite.exec(db, 'CREATE TABLE if not exists data (dt INTEGER, id INTEGER, value TEXT)');
            // the rows are in order of time, except by changes of the system clock
            lastrow = await sqlite.get(db, 'SELECT max(dt) AS dt FROM (SELECT dt FROM data ORDER BY rowid DESC LIMIT 10000)');
            // write the wal in the database and remove it, the archive is only one file
            await sqlite.get(db, 'PRAGMA journal_mode = DELETE');
        } finally {
            await sqlite.close(db);
        }
        if (fs.existsSync(dbfile + '-wal') && fs.statSync(dbfile + '-wal').size) {
            throw new Error('database in use by another process, try again later');
        }
        if (!lastrow || lastrow.dt === null) {
            await _removeDBfile(dbfile);
            return;
        }
        const archive = path.resolve(settings.dbDir, archive_folder);
        await fs.promises.mkdir(archive, { recursive: true });
        const name = path.join(archive, path.basename(dbfile, '.db') + '_' + _getDateTimeSuffix(new Date(lastrow.dt)));
        let filearchived = name + '.db';
        for (let i = 1; fs.existsSync(filearchived); i++) {
            filearchived = `${name}-${i}.db`;
        }
        await fs.promises.rename(dbfile, filearchived);
        archiveLists.delete(archive);
        logger.info(`daqstorage.check-to-archive-db-file '${filearchived}'`, true);
    }

    async function _removeDBfile(dbfile) {
        for (const file of [dbfile, ...sidecars.map(ext => dbfile + ext)]) {
            await fs.promises.rm(file, { force: true });
        }
        logger.info(`daqstorage.remove-db-file '${dbfile}' database deleted!`, true);
    }

    async function _getArchiveFiles(fromts, tots) {
        const archive = path.resolve(settings.dbDir, archive_folder);
        const device = db_daqdata_prefix + id;
        // the time in the file name is without milliseconds
        return (await _listArchive(archive))
            .filter(file => file.device === device && file.from <= tots && file.to + 999 >= fromts)
            .map(file => path.join(archive, file.name));
    }

    async function _readCurrent(mapid, fromts, tots) {
        if (closed) {
            throw new Error('daq node is closed');
        }
        if (boundFile !== db_daqdata_file) {
            return [];      // not created yet
        }
        try {
            if (!db_reader) {
                db_reader = await sqlite.open(db_daqdata_file, sqlite.OPEN_READONLY);
                db_reader.configure('busyTimeout', 5000);
            }
            return await _getTagValues(db_reader, mapid, fromts, tots);
        } catch (err) {
            await _closeReader();
            throw err;
        }
    }

    async function _readArchive(dbfile, mapid, fromts, tots) {
        let db;
        try {
            // not read only: an archive of a previous version can have a journal to recover
            db = await sqlite.open(dbfile, sqlite.OPEN_READWRITE);
        } catch (err) {
            if (!fs.existsSync(dbfile)) {
                return [];      // removed by retention
            }
            throw err;
        }
        try {
            return await _getTagValues(db, mapid, fromts, tots);
        } finally {
            await sqlite.close(db);
        }
    }

    async function _getTagValues(db, mapid, fromts, tots) {
        const rows = await sqlite.all(db, 'SELECT dt, value FROM data WHERE id = ? AND dt BETWEEN ? and ? ORDER BY dt, rowid', [mapid, fromts, tots]);
        for (const row of rows) {
            if (row.value === 'true') {
                row.value = true;
            } else if (row.value === 'false') {
                row.value = false;
            }
        }
        return rows;
    }

    function _addTagMap(mapid, tagid, name) {
        if (!daqTagsMap[tagid]) {
            daqTagsMap[tagid] = { mapid: mapid, name: name };
        }
    }
}

/**
 * Return the parsed file names of the archive, read the directory only if it is changed
 */
async function _listArchive(archive) {
    let mtime;
    try {
        mtime = (await fs.promises.stat(archive)).mtimeMs;
    } catch (err) {
        return [];      // nothing archived yet
    }
    const cached = archiveLists.get(archive);
    if (cached && cached.mtime === mtime) {
        return cached.files;
    }
    const files = [];
    for (const name of (await fs.promises.readdir(archive)).sort()) {
        const range = name.endsWith('.db') && _suffixToTimestamp(name);
        if (range) {
            files.push({ name, device: name.split('_').slice(0, -2).join('_'), from: range.from, to: range.to });
        }
    }
    archiveLists.set(archive, { mtime, files });
    return files;
}

/**
 * Check and remove old data: files with all values older than the limit
 */
async function checkRetention(dtlimit, dbDir, callbackRemoved, callbackError) {
    const archive = path.resolve(dbDir, archive_folder);
    if (!fs.existsSync(archive)) {
        return;
    }
    for (const file of await fs.promises.readdir(archive)) {
        const range = _suffixToTimestamp(file);
        if (range && range.to !== null && range.to < dtlimit.getTime()) {
            try {
                await fs.promises.unlink(path.join(archive, file));
                if (callbackRemoved) {
                    callbackRemoved(file);
                }
            } catch (err) {
                if (callbackError) {
                    callbackError(`daqstorage.checkRetention remove file ${file} failed! ${err}`);
                }
            }
        }
    }
    archiveLists.delete(archive);
}

function _getDateTimeSuffix(dt) {
    var yyyy = dt.getFullYear();
    var mm = dt.getMonth() + 1;
    var dd = dt.getDate();
    if (dd < 10) {
        dd = '0' + dd;
    }
    if (mm < 10) {
        mm = '0' + mm;
    }
    var HH = dt.getHours();
    var MM = dt.getMinutes();
    var SS = dt.getSeconds();
    if (HH < 10) {
        HH = '0' + HH;
    }
    if (MM < 10) {
        MM = '0' + MM;
    }
    if (SS < 10) {
        SS = '0' + SS;
    }
    return '' + yyyy + mm + dd + HH + MM + SS;
}

function _suffixToTimestamp(file) {
    function _parseSuffix(dtText) {
        if (dtText.length >= 14) {
            var yyyy = parseInt(dtText.substring(0, 4));
            var mm = parseInt(dtText.substring(4, 6)) - 1;
            var dd = parseInt(dtText.substring(6, 8));
            var HH = parseInt(dtText.substring(8, 10));
            var MM = parseInt(dtText.substring(10, 12));
            var SS = parseInt(dtText.substring(12, 14));
            return new Date(yyyy, mm, dd, HH, MM, SS).getTime();
        }
        return null;
    }
    var ranges = file.split('_');
    if (ranges.length >= 3) {
        return { from: _parseSuffix(ranges[ranges.length - 2]),
                to: _parseSuffix(ranges[ranges.length - 1])
        };
    }
    return null;
}

module.exports = {
    create: function (data, logger, id, currentStorate) {
        return new DaqNode(data, logger, id, currentStorate);
    },
    checkRetention: checkRetention
};
