'use strict';

const fs = require('fs');
const path = require('path');
const sqlite3 = require('sqlite3').verbose();
const sqlite = require('./sqlite-utils');
const writeInterval = 5000;

function CurrentTagReadings(_settings, _log) {

    const settings = _settings;     // Application settings
    const logger = _log;            // Application logger
    var db_current = null;          // Database of project
    const dataQueue = new Map();    // Tags map
    let writing = null;             // Promise of the running write
    const connection = sqlite.createLimiter(1); // One operation at a time on the connection
    let cleared = false;            // Table cleared during the running write
    let writeTimer = null;
    let closed = null;              // Promise of close

    /**
     * Bind the database resource by create the table if not exist
     */
    var _bind = function () {
        return new Promise(function (resolve, reject) {
            var dbfile = path.join(settings.dbDir, 'currentTagReadings.db');
            var dbfileExist = fs.existsSync(dbfile);
            db_current = new sqlite3.Database(dbfile, function (err) {
                if (err) {
                    logger.error(`currentstorage.bind failed! ${err}`);
                    reject();
                }
                logger.info(`currentstorage.connected-to ${dbfile} database`, true);
            });
            db_current.configure('busyTimeout', 5000);
            // prepare query
            var sql = "CREATE TABLE if not exists currentValues (tagId TEXT PRIMARY KEY, deviceId TEXT, value TEXT);";
            db_current.exec(sql, function (err) {
                if (err) {
                    logger.error(`currentstorage.bind failed! ${err}`);
                    reject();
                } else {
                    sqlite.setFastJournal(db_current).catch(function (err) {
                        logger.warn(`currentstorage.bind set journal failed! ${err}`);
                    }).then(function () {
                        resolve(dbfileExist);
                    });
                }
            });  
        });
    }

    /**
     * Write dataQueue in database, all values in one transaction
     */
    var _writeValues = async function() {
        if (writing || dataQueue.size === 0) return;
        writing = connection(_writeBatch);
        try {
            await writing;
        } finally {
            writing = null;
        }
    }

    var _writeBatch = async function() {
        const written = [];
        let failed = null;
        let stmt;
        cleared = false;
        await sqlite.exec(db_current, 'BEGIN IMMEDIATE');
        try {
            stmt = db_current.prepare("INSERT OR REPLACE INTO currentValues (tagId, deviceId, value) VALUES (?, ?, ?)");
            for (const [tagid, tag] of Array.from(dataQueue)) {
                // replaced or cleared in the meantime
                if (dataQueue.get(tagid) !== tag) continue;
                const [result] = await sqlite.runEach(stmt, [[tagid, tag.deviceId, tag.value]]);
                if (result.error) {
                    failed = result.error;
                } else {
                    written.push([tagid, tag]);
                }
            }
        } finally {
            // before the commit: finalize needs the connection, see sqlite-utils
            if (stmt) await sqlite.finalize(stmt);
        }
        try {
            await sqlite.exec(db_current, 'COMMIT');
        } catch (err) {
            await sqlite.exec(db_current, 'ROLLBACK').catch(() => {});
            if (cleared) {
                await sqlite.exec(db_current, 'DELETE FROM currentValues');
            }
            throw failed || err;
        }
        for (const [tagid, tag] of written) {
            // A replacement received while SQLite was writing belongs to
            // the next flush, even when the caller reused its tag object.
            if (dataQueue.get(tagid) === tag) dataQueue.delete(tagid);
        }
        // the failed values are still queued
        if (failed) throw failed;
    }

    /**
     * Insert the list of values in database tables, if exist replace the value
     * @param {*} tags [{ tagid, deviceId, value}]
     */
    this.setValues = function (tags) {
        for (const tag of tags) {
            dataQueue.set(tag.id, { ...tag });
        }
    }

    /**
     * Get a list of values per device
     * @param {*} deviceId
     */
    this.getValuesByDeviceId = async function (deviceId) {
        try {
            const rows = await connection(() => sqlite.all(db_current, "SELECT tagId, value FROM currentValues WHERE deviceId = ?", [deviceId]));
            return rows.map(row => ({ id: row.tagId, value: row.value }));
        } catch (err) {
            console.error(err);
            throw err;
        }
    }

    /**
     * Write the queued values and close the database
     */
    this.close = function () {
        if (!closed) {
            closed = _close();
        }
        return closed;
    }

    var _close = async function () {
        clearInterval(writeTimer);
        writeTimer = null;
        try {
            await bound;
            if (writing) {
                await writing.catch(() => {});
            }
            await _writeValues();
        } catch (error) {
            logger.error(`currentstorage.close values not saved! ${error}`);
        }
        if (db_current) {
            await sqlite.close(db_current).catch(error => logger.error(`currentstorage.close failed! ${error}`));
        }
    }

    /**
     * Clear all table in database
     */
    this.clearAll = function () {
        return new Promise(function (resolve, reject) {
            if (!db_current) {
                reject('currentstorage.clear failed! (db_current)');
            }
            cleared = true;
            // prepare query
            var sql = "DELETE FROM currentValues;";
            db_current.exec(sql, function (err) {
                if (err) {
                    logger.error(`currentstorage.clear failed! ${err}`);
                    reject();
                } else {
                    resolve(true);
                }
            });
            dataQueue.clear();
        });
    }

    const bound = _bind();
    bound.then(result => {
        logger.info('currentstorage init successful!', true);
        if (closed) return;
        writeTimer = setInterval(async () => {
            try {
                if (db_current) {
                    await _writeValues();
                }
            } catch (error) {
                logger.error(`currentstorage.writeValues failed! ${error}`);
            }
        }, writeInterval);
    }).catch(function (err) {
        logger.error(`currentstorage.failed-to-init ${err}`);
    });
}

module.exports = {
    create: function (data, logger) {
        return new CurrentTagReadings(data, logger);
    },
};