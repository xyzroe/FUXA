/**
 * BACnet Client Driver
 *
 * - one UDP socket per interface:port shared by every FUXA BACnet device (transport-hub.js)
 * - discovery targeted to the configured device ids (discovery.js)
 * - polling and object names through batched ReadPropertyMultiple (rpm-reader.js)
 * - short rate-limited diagnostics (diagnostics.js, FUXA_BACNET_DEBUG=1 for per-request lines)
 */

'use strict';
var bacnet;
const utils = require('../../utils');
const deviceUtils = require('../device-utils');
const bacnetSeg = require('./segmentation');
const transportHub = require('./transport-hub');
const discovery = require('./discovery');
const rpm = require('./rpm-reader');
const diagnostics = require('./diagnostics');
const { setStallTimeout, clearStallTimeout, patchRequestTimeout } = require('./stall-timer');

const PROP_PRESENT_VALUE = 85;
const PROP_OBJECT_NAME = 77;
const OBJECT_TYPE_DEVICE = 8;
const HUB_LOG_INTERVAL_MS = 60000;
const ANALOG_TYPES = [0, 1, 2];            // AI AO AV: PRESENT_VALUE is REAL
const BINARY_TYPES = [3, 4, 5];            // BI BO BV: ENUMERATED
const MULTISTATE_TYPES = [13, 14, 19];     // MSI MSO MSV: Unsigned
const COMMANDABLE_TYPES = [1, 2, 4, 5, 14, 19]; // objects with a priority array (AV/BV optionally)

function BACNETclient(_data, _logger, _events, _runtime) {

    var runtime = _runtime;
    var data = _data;                   // Current Device data { id, name, tags, enabled, ... }
    var logger = _logger;               // Logger
    var working = false;                // Working flag to manage overloading polling and connection
    var browsing = false;               // Browse has its own lock so polling continues
    var connected = false;              // Connected flag
    var lastStatus = '';                // Last Device status
    var events = _events;               // Events to commit change to runtime
    var client = null;
    var generation = 0;                 // Connect attempt generation, late callbacks of old attempts are ignored
    var pendingDiscovery = null;        // Running discovery (cancelled on disconnect)
    var hubKey = null;                  // interface:port of the shared transport, null when the old path is used
    var lastHubLog = 0;
    var apduTimeout = 6000;

    var varsValue = {};                 // Signale to send to frontend { id, type, value }
    var requestItemsMap = {};           // deviceId -> { object 'type-instance': [Tags that use the object] }
    var objectsMapToRead = {};          // deviceId -> [{type, instance}]
    var writeErrors = {};               // last write failure per Tag id
    var lastTimestampValue;             // Last Timestamp of real values read
    var overloading = 0;                // Overloading counter to mange the break connection
    var pollCycle = 0;                  // Polling cycle number, an abandoned cycle sends nothing more
    var pollingActive = false;          // A polling cycle is running
    var lastProgress = 0;               // Last settled request of the running cycle (monotonic ms)

    var devices = {};                   // Devices found { id, maxApdu, segmentation, vendorId, address }
    // Many BACnet devices accept only a few concurrent transactions: limit requests per device address
    const MAX_INFLIGHT_PER_DEVICE = Math.max(1, parseInt(_data && _data.property && _data.property.maxInFlight) || 2);
    const MAX_OBJECTS_PER_REQUEST = Math.max(1, parseInt(_data && _data.property && _data.property.maxObjectsPerRequest) || rpm.DEFAULT_MAX_OBJECTS);
    const RETRY_ATTEMPTS = 3;
    const RETRY_DELAY_MS = 300;
    var deviceLimiter = bacnetSeg.createKeyedLimiter(MAX_INFLIGHT_PER_DEVICE);
    var diag = diagnostics.createDiagnostics({ name: (_data && _data.name) || 'bacnet', logger: _logger });
    var _limitKey = function (address) {
        if (!address) return '?';
        if (typeof address === 'string') return address;
        return `${address.forwardedFrom || ''}|${address.address || ''}`;
    };

    /**
     * Connect the client to BACnet device
     */
    this.connect = function () {
        return new Promise(function (resolve, reject) {
            if (!data.property) {
                logger.error(`'${data.name}' missing connection data!`);
                _emitStatus('connect-failed');
                _clearVarsValue();
                reject(new Error('missing connection data'));
                return;
            }
            if (!_checkWorking(true)) {
                reject(new Error('busy'));
                return;
            }
            const gen = ++generation;
            logger.info(`'${data.name}' try to open BACnet`, true);
            _connect(gen).then(() => {
                if (gen !== generation) {
                    reject(new Error('cancelled'));
                    return;
                }
                logger.info(`'${data.name}' connected!`, true);
                connected = true;
                _emitStatus('connect-ok');
                _checkWorking(false);
                resolve();
            }, reason => {
                if (gen !== generation) {
                    reject(reason instanceof Error ? reason : new Error(String(reason)));
                    return;
                }
                logger.error(`'${data.name}' connect failed! ${reason && reason.message ? reason.message : reason}`);
                _closeClient();
                _emitStatus('connect-error');
                _clearVarsValue();
                _checkWorking(false);
                reject(reason instanceof Error ? reason : new Error(String(reason)));
            });
        });
    }

    /**
     * Disconnect the BACnet client (also during connect)
     */
    this.disconnect = function () {
        return new Promise(function (resolve) {
            generation++;
            try {
                _closeClient();
            } catch (err) {
                logger.error(`'${data.name}' disconnect failure! ${err}`);
            }
            connected = false;
            working = false;
            pollingActive = false;
            overloading = 0;
            _emitStatus('connect-off');
            _clearVarsValue();
            resolve(true);
        });
    }

    /**
     * Browse Devices Objects, read the objects of gived device. Always settles.
     */
    this.browse = function (node) {
        return new Promise(function (resolve, reject) {
            if (!node) {
                _askName(Object.values(devices)).then(() => resolve(Object.values(devices)),
                    () => resolve(Object.values(devices)));
            } else if (node.id) {
                if (node.parent) {      // BACnet object => nothing to expand
                    resolve([]);
                    return;
                }
                if (browsing) {
                    reject(new Error('browse already running'));
                    return;
                }
                browsing = true;
                _readObjectList(node.id).then(result => {
                    browsing = false;
                    resolve(result);
                }, err => {
                    browsing = false;
                    logger.error(`'${data.name}' browse failure! ${err}`);
                    reject(err);
                });
            } else {
                reject(new Error('invalid browse node'));
            }
        });
    }

    // Wraps client.readPropertyMultiple (through the per-device limiter) into a Promise.
    this.apiFunctionWrapper = function (deviceAddress, requestArray) {
        return deviceLimiter(_limitKey(deviceAddress), () => _readMultiple(deviceAddress, requestArray));
    }

    var _readMultiple = function (deviceAddress, requestArray) {
        return new Promise((res, rej) => {
            if (!client) return rej(new Error('not connected'));
            const t0 = Date.now();
            client.readPropertyMultiple(deviceAddress, requestArray, (err, value) => {
                diag.request({ peer: _limitKey(deviceAddress), service: 'readPropertyMultiple', batch: requestArray.length, elapsedMs: Date.now() - t0, code: err ? String(err.message || err) : 'ok' });
                err ? rej(err) : res(value);
            });
        });
    }

    /**
     * Read the tags of every device (batched, devices in parallel), emit values, save DAQ
     */
    this.polling = async function () {
        if (!_beginPolling()) {
            diag.cycle({ skipped: true });
            _emitStatus('connect-busy');
            return;
        }
        const gen = generation;
        const cycle = ++pollCycle;
        const isCurrent = () => gen === generation && cycle === pollCycle;
        pollingActive = true;
        lastProgress = performance.now();
        try {
            const ids = Object.keys(objectsMapToRead);
            const results = await Promise.all(ids.map(id => _pollDevice(id, isCurrent)));
            if (!isCurrent()) return;
            let anyValues = false;
            for (const r of results) {
                if (!r || !r.result.length) continue;
                anyValues = true;
                let varsValueChanged = await _updateVarsValue(r.deviceId, r.result);
                if (this.addDaq && !utils.isEmptyObject(varsValueChanged)) {
                    this.addDaq(varsValueChanged, data.name, data.id);
                }
            }
            if (anyValues) {
                lastTimestampValue = new Date().getTime();
                _emitValues(varsValue);
                if (lastStatus !== 'connect-ok') {
                    _emitStatus('connect-ok');
                }
            }
            _logHubStats();
        } catch (err) {
            logger.error(`'${data.name}' polling error! ${err}`);
        } finally {
            if (isCurrent()) {
                pollingActive = false;
                _checkWorking(false);
            }
        }
    }

    var _pollDevice = async function (deviceId, isCurrent) {
        const device = devices[deviceId];
        const address = device ? _getDeviceAddress(device) : null;
        const objects = objectsMapToRead[deviceId] || [];
        if (!address || !objects.length || !client) {
            if (objects.length) diag.error('unknown-device', { peer: `device ${deviceId}`, detail: 'not discovered, not polled' });
            return null;
        }
        const t0 = Date.now();
        const replyTimes = [];
        const track = (send) => {
            if (!isCurrent()) return Promise.reject(new Error('cancelled'));
            return send().finally(() => { if (isCurrent()) lastProgress = performance.now(); });
        };
        const out = await rpm.readAll({
            objects,
            propertyId: PROP_PRESENT_VALUE,
            device,
            apduTimeout,
            concurrency: MAX_INFLIGHT_PER_DEVICE,
            logger,
            limit: (fn) => deviceLimiter(_limitKey(address), fn),
            request: (batch) => track(() => {
                const t = Date.now();
                return _readMultiple(address, batch.map(o => ({ objectId: { type: o.type, instance: o.instance }, properties: [{ id: PROP_PRESENT_VALUE }] })))
                    .then(v => { replyTimes.push(Date.now() - t); return v; });
            }),
            readOne: (obj) => track(() => _readValues(address, obj, PROP_PRESENT_VALUE))
        });
        if (!isCurrent()) return null;
        const result = [];
        for (const v of out.values) {
            const val = v.value;
            const first = Array.isArray(val) ? val[0] : val;
            const raw = first && typeof first === 'object' && 'value' in first ? first.value : first;
            result.push({ address: _formatId(v.objectId.type, v.objectId.instance), rawValue: raw, type: v.objectId.type });
        }
        if (out.errors.length) {
            const e = out.errors[0];
            diag.error('read', { peer: _limitKey(address), service: 'readPropertyMultiple', code: String(e.error).slice(0, 60), detail: `${out.errors.length}/${objects.length} objects failed, first ${e.objectId.type}:${e.objectId.instance}` });
        }
        const failedBatches = out.values.length ? (out.errors.length ? 1 : 0) : (out.errors.length ? out.stats.batches : 0);
        diag.cycle({
            objects: objects.length, batches: out.stats.batches, largestRequest: out.stats.maxBatch,
            values: out.values.length, tags: result.reduce((n, r) => n + _getObjectTags(deviceId, r.address).length, 0),
            errors: out.errors.length, durationMs: Date.now() - t0,
            okBatches: Math.max(0, out.stats.batches - failedBatches), failedBatches, timeouts: out.stats.timeouts,
            replyTimesMs: replyTimes, batchSize: device.rpmBatchSize || Math.min(MAX_OBJECTS_PER_REQUEST, objects.length)
        });
        return { deviceId, result };
    }

    /**
     * Load Objects (Tags) to read by polling
     */
    this.load = function (_data) {
        data = JSON.parse(JSON.stringify(_data));
        try {
            requestItemsMap = {};
            objectsMapToRead = {};
            varsValue = {};             // drop the values of removed Tags and of Tags moved to another object
            var count = Object.keys(data.tags).length;
            for (var id in data.tags) {
                const tag = data.tags[id];
                const obj = _parseObjectId(tag.address);
                if (!obj) {
                    logger.warn(`'${data.name}' tag '${tag.name || id}' ignored, invalid address '${tag.address}'`);
                    continue;
                }
                const deviceId = tag.memaddress;
                if (!requestItemsMap[deviceId]) {
                    requestItemsMap[deviceId] = {};
                    objectsMapToRead[deviceId] = [];
                }
                // more Tags can use the same object: it is read once and its value goes to all of them
                const key = _formatId(obj.type, obj.instance);
                if (!requestItemsMap[deviceId][key]) {
                    requestItemsMap[deviceId][key] = [];
                    objectsMapToRead[deviceId].push(obj);
                }
                requestItemsMap[deviceId][key].push(tag);
            }
            logger.info(`'${data.name}' data loaded (${count})`, true);
        } catch (err) {
            logger.error(`'${data.name}' load error! ${err}`);
        }
    }

    /**
     * Return Objects (Tags) values array { id: <name>, value: <value>, type: <type> }
     */
    this.getValues = function () {
        return data.tags;
    }

    /**
     * Return Tag value { id: <name>, value: <value>, ts: <lastTimestampValue> }
     */
    this.getValue = function (id) {
        if (varsValue[id]) {
            return {id: id, value: varsValue[id].value, ts: lastTimestampValue };
        }
        return null;
    }

    /**
     * Return Device status Connected/Disconnected 'connect-off', 'connect-ok', 'connect-error'
     */
    this.getStatus = function () {
        return lastStatus;
    }

    /**
     * Return Objects (Tag) property
     */
    this.getTagProperty = function (id) {
        if (data.tags[id]) {
            return { id: id, name: data.tags[id].name, type: data.tags[id].type, format: data.tags[id].format};
        } else {
            return null;
        }
    }

    /**
     * Set Tag value, used to set value from frontend.
     * Empty value (null, undefined, '') writes NULL = relinquish the priority slot (commandable objects only).
     * Priority from tag.options.priority (1-16, default 16). On failure returns false and the reason
     * is kept for getWriteError(tagId), so the runtime can report it to the client.
     */
    this.setValue = async function (tagId, value) {
        const tag = data.tags[tagId];
        if (!tag) {
            return false;
        }
        delete writeErrors[tagId];
        const fail = (msg) => {
            writeErrors[tagId] = msg;
            logger.error(`'${data.name}' _writeProperty error! tag '${tag.name || tagId}': ${msg}`);
            return false;
        };
        var obj = _parseObjectId(tag.address);
        if (!obj) {
            return fail(`invalid address '${tag.address}'`);
        }
        obj = { type: parseInt(obj.type), instance: parseInt(obj.instance) };
        let tvalue, priority;
        try {
            priority = _writePriority(tag);
            if (!_isEmptyWrite(value)) {
                value = await deviceUtils.tagRawCalculator(value, tag, runtime);
            }
            tvalue = _encodeWriteValue(obj.type, value);
        } catch (err) {
            return fail(err.message);
        }
        const device = devices[tag.memaddress];
        const address = device ? _getDeviceAddress(device) : null;
        if (!address) {
            return fail(`device ${tag.memaddress} not discovered`);
        }
        return _writeProperty(address, obj, tvalue, priority).then(() => {
            logger.info(`'${data.name}' setValue(${tagId}, ${tvalue.type === _appTag('NULL', 0) ? 'NULL' : tvalue.value} @${priority})`, true, true);
            _refreshAfterWrite(tag.memaddress, address, obj);
            return true;
        }, reason => {
            writeErrors[tagId] = String((reason && reason.message) || reason || 'write failed');
            logger.error(`'${data.name}' _writeProperty error! ${(reason && reason.stack) || reason}`);
            return false;
        });
    }

    /**
     * Reason of the last failed write of the Tag (null after a successful write)
     */
    this.getWriteError = function (tagId) {
        return writeErrors[tagId] || null;
    }

    /**
     * Is Connected true/false
     */
    this.isConnected = function () {
        return connected;
    }

    /**
     * Set the callback to set value to DAQ
     */
    this.bindAddDaq = function (fnc) {
        this.addDaq = fnc;                          // Add the DAQ value to db history
    }
    this.addDaq = null;                             // Callback to add the DAQ value to db history

    /**
     * Return the timestamp of last read tag operation on polling
     * @returns
     */
     this.lastReadTimestamp = () => {
        return lastTimestampValue;
    }

    /**
     * Return the Daq settings of Tag
     * @returns
     */
    this.getTagDaqSettings = (tagId) => {
        return data.tags[tagId] ? data.tags[tagId].daq : null;
    }

    /**
     * Set Daq settings of Tag
     * @returns
     */
    this.setTagDaqSettings = (tagId, settings) => {
        if (data.tags[tagId]) {
            utils.mergeObjectsValues(data.tags[tagId].daq, settings);
        }
    }

    var _closeClient = function () {
        if (pendingDiscovery && typeof pendingDiscovery.cancel === 'function') {
            try { pendingDiscovery.cancel(); } catch (e) { /* ignore */ }
        }
        pendingDiscovery = null;
        const c = client;
        client = null;
        hubKey = null;
        // requests of the closed client must not hold the slots of the next connection
        deviceLimiter = bacnetSeg.createKeyedLimiter(MAX_INFLIGHT_PER_DEVICE);
        if (c) {
            try { c.close(); } catch (err) { logger.warn(`'${data.name}' close failed: ${err}`); }
        }
    }

    var _logHubStats = function () {
        if (!hubKey) return;
        const now = Date.now();
        if (now - lastHubLog < HUB_LOG_INTERVAL_MS) return;
        lastHubLog = now;
        const st = transportHub.getStats()[hubKey];
        if (st) diag.hub({ unmatchedBySource: st.unmatchedBySource, malformed: st.malformed, inFlight: st.pending });
    }

    var _libVersion = function () {
        try { return require('node-bacnet/package.json').version; } catch (e) { return '?'; }
    }

    /**
     * Connect the client to device: bind (shared transport), then discover the configured devices.
     * @param {number} gen connect attempt generation
     */
    var _connect = async function (gen) {
        var ipInterface = data.property.address || '0.0.0.0';
        var port;
        if (data.property.address && data.property.address.indexOf(':') !== -1) {
            ipInterface = data.property.address.substring(0, data.property.address.indexOf(':'));
            port = data.property.address.substring(data.property.address.indexOf(':') + 1);
        }
        // the project field is (historically) called adpuTimeout, node-bacnet expects apduTimeout
        apduTimeout = parseInt(data.property.adpuTimeout) || parseInt(data.property.apduTimeout) || 6000;
        var settings = {
            interface: ipInterface,
            port: parseInt(port) || 47808,
            apduTimeout: apduTimeout
        };
        if (data.property.broadcastAddress) {
            settings.broadcastAddress = data.property.broadcastAddress;
        }
        if (ipInterface !== '0.0.0.0' && utils.getNetworkInterfaces().indexOf(ipInterface) === -1) {
            throw new Error(`'${data.name}' selected interface don't exist! (${ipInterface})`);
        }

        let transport = null;
        if (data.property.sharedTransport !== false) {
            try {
                transport = transportHub.acquire({ interface: ipInterface, port: settings.port, broadcastAddress: settings.broadcastAddress, logger });
                settings.transport = transport;
            } catch (err) {
                logger.warn(`'${data.name}' shared transport unavailable, using own socket: ${err}`);
                transport = null;
            }
        }
        const c = new bacnet(settings);
        if (transport) {
            if (c._transport === transport) {
                transportHub.attach(c, transport);
                hubKey = transport._hub && transport._hub.key;
            } else {
                // client ignored the transport option (mock or other library): keep the old path
                try { transport.close(); } catch (e) { /* ignore */ }
                transport = null;
            }
        }
        patchRequestTimeout(c);
        if (typeof c.on === 'function') {
            c.on('error', (err) => {
                diag.error('transport', { peer: `${ipInterface}:${settings.port}`, code: err && (err.code || err.message) });
            });
        }
        if (gen !== generation) {
            try { c.close(); } catch (e) { /* ignore */ }
            throw new Error('cancelled');
        }
        client = c;
        const hubStats = hubKey ? transportHub.getStats()[hubKey] : null;
        diag.start({ version: _libVersion(), apduTimeout, batchCap: MAX_OBJECTS_PER_REQUEST, maxInFlight: MAX_INFLIGHT_PER_DEVICE,
            address: `${ipInterface}:${settings.port}`, sharedClients: hubStats ? hubStats.clients : 1 });
        try {
            if (bacnetSeg.patchSegmentation(c, { timeout: apduTimeout * 2 })) {
                logger.info(`'${data.name}' BACnet segmented-response handler installed`);
            }
        } catch (err) {
            logger.warn(`'${data.name}' BACnet segmentation patch failed: ${err}`);
        }

        const expectedIds = Object.keys(requestItemsMap).map(Number).filter(n => Number.isFinite(n));
        diag.whoIs(settings.broadcastAddress);
        const disc = discovery.discover(c, {
            target: settings.broadcastAddress,
            expectedIds,
            timeoutMs: Math.max(5000, parseInt(data.property.discoveryTimeout) || 0),
            setTimeout: setStallTimeout,
            clearTimeout: clearStallTimeout,
            readProperty: (addr, obj, prop) => _readPropertyResponse(addr, obj, prop)
        });
        pendingDiscovery = disc;
        let res;
        try {
            res = await disc;
        } finally {
            if (pendingDiscovery === disc) pendingDiscovery = null;
        }
        if (gen !== generation) throw new Error('cancelled');
        devices = {};
        for (const id of Object.keys(res.devices || {})) {
            const d = res.devices[id];
            devices[id] = Object.assign({}, d, { id: d.id !== undefined ? d.id : Number(id), name: d.name || ('DeviceId ' + id), maxObjects: MAX_OBJECTS_PER_REQUEST });
            diag.iAm({ address: d.address, deviceId: id, maxApdu: d.maxApdu, segmentation: d.segmentation, vendorId: d.vendorId, accepted: true, reason: d.probed ? 'probed' : undefined });
        }
        const perDevice = {};
        Object.keys(objectsMapToRead).forEach(id => {
            const tags = Object.values(requestItemsMap[id]).reduce((n, list) => n + list.length, 0);
            perDevice[id] = { tags, objects: objectsMapToRead[id].length };
        });
        diag.tagCheck(perDevice, Object.keys(perDevice).filter(id => !devices[id]));
    }

    /**
     * Ask all devices name
     * @param {*} devices
     */
    var _askName = async function (list) {
        for (const device of list || []) {
            const address = _getDeviceAddress(device);
            if (!address) continue;
            const rp = await _readProperty(address, { type: OBJECT_TYPE_DEVICE, instance: device.deviceId }, PROP_OBJECT_NAME);
            if (rp) {
                device.name = rp.value;
                device.class = _getObjectClass(device.type);
            }
        }
    }

    /**
     * Read Objects list of device, in Device Object; names through batched RPM (fallback ReadProperty)
     * @param {*} instance
     */
    var _readObjectList = async function(instance) {
        const device = devices[instance];
        const address = device ? _getDeviceAddress(device) : null;
        if (!address) {
            throw new Error(`device ${instance} not discovered`);
        }
        const deviceObject = {type: OBJECT_TYPE_DEVICE, instance: parseInt(instance)};
        let value;
        try {
            value = await bacnetSeg.withRetry(() => _readPropertyResponse(address, deviceObject,
                bacnet.enum.PropertyIdentifier.OBJECT_LIST), 2, RETRY_DELAY_MS);
        } catch (err) {
            logger.warn(`'${data.name}' complete object-list read failed; retrying by array index: ${err}`);
            try {
                value = { values: await _readObjectListByIndex(address, deviceObject) };
            } catch (err2) {
                logger.error(`'${data.name}' _readObjectList error! ${err2}`);
                return [];
            }
        }
        if (!(value && value.values && value.values.length)) {
            return [];
        }
        var objects = [];
        for (var index in value.values) {
            var object = value.values[index] && value.values[index].value;
            if (!object || typeof object !== 'object') continue;
            object.parent = instance;
            if (_isObjectToShow(object.type)) {
                objects.push(object);
            }
        }
        logger.info(`'${data.name}' reading ${objects.length} objects...`);
        const names = {};
        if (objects.length && typeof client.readPropertyMultiple === 'function') {
            try {
                const out = await rpm.readAll({
                    objects: objects.map(o => ({ type: o.type, instance: o.instance })),
                    propertyId: PROP_OBJECT_NAME,
                    device: { maxApdu: device.maxApdu, maxObjects: 20, rpmSupported: device.rpmSupported },
                    responseBytesPerObject: 80,
                    apduTimeout,
                    concurrency: MAX_INFLIGHT_PER_DEVICE,
                    limit: (fn) => deviceLimiter(_limitKey(address), fn),
                    request: (batch) => _readMultiple(address, batch.map(o => ({ objectId: { type: o.type, instance: o.instance }, properties: [{ id: PROP_OBJECT_NAME }] }))),
                    readOne: (obj) => _readValues(address, obj, PROP_OBJECT_NAME)
                });
                for (const v of out.values) {
                    const first = Array.isArray(v.value) ? v.value[0] : v.value;
                    const name = first && typeof first === 'object' && 'value' in first ? first.value : first;
                    if (name !== undefined && name !== null) names[`${v.objectId.type}:${v.objectId.instance}`] = name;
                }
            } catch (err) {
                logger.warn(`'${data.name}' batched object-name read failed: ${err}`);
            }
        }
        // missing names (RPM unsupported, per-object errors): read one by one
        const missing = objects.filter(o => names[`${o.type}:${o.instance}`] === undefined);
        const BATCH_SIZE = 10;
        for (let i = 0; i < missing.length; i += BATCH_SIZE) {
            const batch = missing.slice(i, i + BATCH_SIZE);
            const res = await Promise.all(batch.map(o => _readProperty(address, { type: o.type, instance: o.instance }, PROP_OBJECT_NAME)));
            res.forEach(r => { if (r) names[`${r.type}:${r.instance}`] = r.value; });
        }
        let resolvedCount = 0;
        for (const object of objects) {
            const name = names[`${object.type}:${object.instance}`];
            if (name !== undefined) {
                resolvedCount++;
                object.id = _formatId(object.type, object.instance);
                object.name = name;
                object.class = _getObjectClass(object.type);
            }
        }
        if (resolvedCount !== objects.length) {
            logger.warn(`'${data.name}' _readObjectList partial: ${resolvedCount}/${objects.length} objects named`);
        }
        logger.info(`'${data.name}' read ${resolvedCount}/${objects.length} object names`);
        return objects;
    }

    /**
     * Read an object-list one array element at a time. BACnet devices that do
     * not support segmented responses can abort a complete object-list read
     * when the list is larger than one APDU.
     */
    var _readObjectListByIndex = async function(address, deviceObject) {
        const lengthValue = await bacnetSeg.withRetry(() => _readPropertyResponse(address, deviceObject,
            bacnet.enum.PropertyIdentifier.OBJECT_LIST, { arrayIndex: 0 }), RETRY_ATTEMPTS, RETRY_DELAY_MS);
        const length = lengthValue && lengthValue.values && lengthValue.values[0]
            ? Number(lengthValue.values[0].value) : NaN;
        if (!Number.isSafeInteger(length) || length < 0) {
            throw new Error('invalid object-list array length');
        }

        const values = [];
        let failed = 0;
        const BATCH_SIZE = 10;
        const DELAY_MS = 100;
        for (let start = 1; start <= length; start += BATCH_SIZE) {
            const end = Math.min(start + BATCH_SIZE - 1, length);
            const batch = [];
            for (let arrayIndex = start; arrayIndex <= end; arrayIndex++) {
                batch.push(bacnetSeg.withRetry(() => _readPropertyResponse(address, deviceObject,
                    bacnet.enum.PropertyIdentifier.OBJECT_LIST, { arrayIndex: arrayIndex }), RETRY_ATTEMPTS, RETRY_DELAY_MS)
                    .catch(err => {
                        failed++;
                        logger.warn(`'${data.name}' object-list[${arrayIndex}] read failed: ${err}`);
                        return null;
                    }));
            }
            const batchValues = await Promise.all(batch);
            for (const value of batchValues) {
                if (value && value.values) {
                    values.push(...value.values);
                }
            }
            if (end < length) {
                await new Promise(r => setTimeout(r, DELAY_MS));
            }
        }
        if (failed) {
            logger.warn(`'${data.name}' object-list partial: ${length - failed}/${length} entries read`);
            if (failed === length) {
                throw new Error('object-list read by index failed');
            }
        }
        return values;
    }

    // ReadProperty through the per-device limiter, with a hard deadline so a lost callback cannot hang
    var _readPropertyResponse = function(address, bacobj, property, options) {
        return deviceLimiter(_limitKey(address), () => _readPropertyNow(address, bacobj, property, options));
    }

    // ReadProperty value array, not limited (rpm-reader runs it inside the limiter)
    var _readValues = function (address, obj, property) {
        return _readPropertyNow(address, obj, property).then(v => {
            if (!v || !Array.isArray(v.values)) throw new Error('INVALID_DECODING: malformed ReadProperty reply');
            return v.values;
        });
    }

    var _readPropertyNow = function(address, bacobj, property, options) {
        return new Promise((res, rej) => {
            const c = client;
            if (!c) return rej(new Error('not connected'));
            let done = false;
            const timer = setStallTimeout(() => { if (!done) { done = true; rej(new Error('ERR_TIMEOUT: no reply (deadline)')); } }, apduTimeout * 3 + 1000);
            const cb = (err, value) => {
                if (done) return;
                done = true;
                clearStallTimeout(timer);
                err ? rej(err) : res(value);
            };
            try {
                if (options) {
                    c.readProperty(address, bacobj, property, options, cb);
                } else {
                    c.readProperty(address, bacobj, property, cb);
                }
            } catch (err) {
                cb(err);
            }
        });
    }

    /**
     * Read Object property, Object are defined with type and instance
     * @param {*} bacobj
     * @param {*} property
     */
    var _readProperty = function(address, bacobj, property) {
        return new Promise(function (resolve) {
            bacnetSeg.withRetry(() => _readPropertyResponse(address, bacobj, property), 2, RETRY_DELAY_MS).then((value) => {
                if (value && value.values && value.values[0] && value.values[0].value !== undefined) {
                    resolve({ type: bacobj.type, instance: bacobj.instance, value: value.values[0].value });
                } else {
                    resolve();
                }
            }, (err) => {
                logger.error(`'${data.name}' _readProperty error! ${err}`);
                resolve();
            });
        });
    }

    var _appTag = function (name, fallback) {
        const tags = bacnet && bacnet.enum && bacnet.enum.ApplicationTag;
        return tags && tags[name] !== undefined ? tags[name] : fallback;
    }

    var _isEmptyWrite = function (value) {
        return value === null || value === undefined || (typeof value === 'string' && value.trim() === '');
    }

    var _writePriority = function (tag) {
        const p = tag.options && tag.options.priority;
        if (_isEmptyWrite(p)) return 16;
        const n = Number(p);
        if (!Number.isInteger(n) || n < 1 || n > 16) {
            throw new Error(`invalid write priority '${p}' (1-16)`);
        }
        return n;
    }

    /**
     * Encode the value with the application tag the object type expects for PRESENT_VALUE:
     * analog = REAL, binary = ENUMERATED (0/1), multi-state = UNSIGNED (state >= 1), empty = NULL (relinquish)
     */
    var _encodeWriteValue = function (type, value) {
        if (_isEmptyWrite(value)) {
            if (!COMMANDABLE_TYPES.includes(type)) {
                throw new Error('empty value (relinquish) is only allowed for commandable objects (AO, AV, BO, BV, MSO, MSV)');
            }
            return { type: _appTag('NULL', 0), value: null };
        }
        if (ANALOG_TYPES.includes(type)) {
            const n = typeof value === 'number' ? value : Number(String(value).trim());
            if (!Number.isFinite(n)) throw new Error(`invalid analog value '${value}'`);
            return { type: _appTag('REAL', 4), value: n };
        }
        if (BINARY_TYPES.includes(type)) {
            const v = typeof value === 'string' ? value.trim().toLowerCase() : value;
            const map = { 'true': 1, 'false': 0, '1': 1, '0': 0 };
            const n = (v === true || v === 1) ? 1 : (v === false || v === 0) ? 0 : map[v];
            if (n === undefined) throw new Error(`invalid binary value '${value}' (0/1)`);
            return { type: _appTag('ENUMERATED', 9), value: n };
        }
        if (MULTISTATE_TYPES.includes(type)) {
            const n = typeof value === 'number' ? value : Number(String(value).trim());
            if (!Number.isInteger(n) || n < 1) throw new Error(`invalid multi-state value '${value}' (integer >= 1)`);
            return { type: _appTag('UNSIGNED_INTEGER', 2), value: n };
        }
        throw new Error(`write to object type ${type} is not supported`);
    }

    var _writeProperty = function(address, bacobj, tvalue, priority) {
        return deviceLimiter(_limitKey(address), () => new Promise((resolve, reject) => {
            if (!client) return reject(new Error('not connected'));
            client.writeProperty(address, bacobj, bacnet.enum.PropertyIdentifier.PRESENT_VALUE, [tvalue], { priority: priority || 16 }, (err) => {
                err ? reject(err) : resolve();
            });
        }));
    }

    /**
     * Read back PRESENT_VALUE after a write, so the client shows the value the device really took
     * (a higher priority or a relinquish default may override it); errors are only logged.
     */
    var _refreshAfterWrite = function (deviceId, address, obj) {
        if (!client || typeof client.readProperty !== 'function') return;
        const gen = generation;
        _readPropertyResponse(address, { type: obj.type, instance: obj.instance }, PROP_PRESENT_VALUE).then(async (v) => {
            if (gen !== generation || !v || !Array.isArray(v.values)) return;
            const first = v.values[0];
            const raw = first && typeof first === 'object' && 'value' in first ? first.value : first;
            await _updateVarsValue(deviceId, [{ address: _formatId(obj.type, obj.instance), rawValue: raw, type: obj.type }]);
            lastTimestampValue = new Date().getTime();
            _emitValues(varsValue);
        }).catch(err => {
            logger.warn(`'${data.name}' read after write failed ${obj.type}-${obj.instance}: ${err && err.message || err}`);
        });
    }

    /**
     * Return the Device
     * @param {*} deviceId
     */
    var _getDevice = function (deviceId) {
        for (var id in devices) {
            if (devices[id].deviceId === deviceId) {
                return devices[id];
            }
        }
        return null;
    }

    /**
     * Search and return the object
     * @param {*} objs
     * @param {*} type
     * @param {*} instance
     */
    var _getObject = function (objs, type, instance) {
        for (var index in objs) {
            if (objs[index] && objs[index].type === type && objs[index].instance === instance) {
                return objs[index];
            }
        }
        return null;
    }

    /**
     * Return the object class text
     * @param {*} type
     */
    var _getObjectClass = function (type) {
        if (type === bacnet.enum.ObjectType.DEVICE) {
            return 'Device';
        } else if (type === bacnet.enum.ObjectType.ANALOG_INPUT) {
            return 'Variable';
        } else if (type === bacnet.enum.ObjectType.ANALOG_OUTPUT) {
            return 'Variable';
        } else if (type === bacnet.enum.ObjectType.ANALOG_VALUE) {
            return 'Variable';
        } else if (type === bacnet.enum.ObjectType.BINARY_INPUT) {
            return 'Variable';
        } else if (type === bacnet.enum.ObjectType.BINARY_OUTPUT) {
            return 'Variable';
        } else if (type === bacnet.enum.ObjectType.BINARY_VALUE) {
            return 'Variable';
        } else if (type === bacnet.enum.ObjectType.MULTI_STATE_INPUT) {
            return 'Variable';
        } else if (type === bacnet.enum.ObjectType.MULTI_STATE_OUTPUT) {
            return 'Variable';
        } else if (type === bacnet.enum.ObjectType.MULTI_STATE_VALUE) {
            return 'Variable';
        } else {
            return 'Object';
        }
    }

    /**
     * Return if is a object to shoe and config (only Analog and Digital)
     * @param {*} type
     */
    var _isObjectToShow = function (type) {
        if (type === bacnet.enum.ObjectType.DEVICE) {
            return false;
        } else if (type === bacnet.enum.ObjectType.ANALOG_INPUT) {
            return true;
        } else if (type === bacnet.enum.ObjectType.ANALOG_OUTPUT) {
            return true;
        } else if (type === bacnet.enum.ObjectType.ANALOG_VALUE) {
            return true;
        } else if (type === bacnet.enum.ObjectType.BINARY_INPUT) {
            return true;
        } else if (type === bacnet.enum.ObjectType.BINARY_OUTPUT) {
            return true;
        } else if (type === bacnet.enum.ObjectType.BINARY_VALUE) {
            return true;
        } else if (type === bacnet.enum.ObjectType.MULTI_STATE_INPUT) {
            return true;
        } else if (type === bacnet.enum.ObjectType.MULTI_STATE_OUTPUT) {
            return true;
        } else if (type === bacnet.enum.ObjectType.MULTI_STATE_VALUE) {
            return true;
        } else {
            return false;
        }
    }

    /**
     * Update the Tags values read, return the Tags to save in DAQ (by the DAQ settings of the Tag)
     * @param {*} vars
     */
    var _updateVarsValue = async (deviceId, vars) => {
        const timestamp = new Date().getTime();
        const tagsToSave = {};
        for (const item of vars) {
            for (const tag of _getObjectTags(deviceId, item.address)) {
                // keep the entry between cycles: the previous raw value is needed to detect a change
                const current = varsValue[tag.id] || (varsValue[tag.id] = { id: tag.id });
                current.type = item.type;
                current.daq = tag.daq;
                current.changed = !Object.is(current.rawValue, item.rawValue);
                current.rawValue = item.rawValue;
                if (utils.isNullOrUndefined(item.rawValue)) {
                    current.value = null;
                } else {
                    // the deadband compares with the previous value before scaling, which is not kept for scaled tags
                    const previous = _isScaled(tag) ? null : current.value;
                    current.value = await deviceUtils.tagValueCompose(item.rawValue, previous, tag, runtime);
                    if (this.addDaq && deviceUtils.tagDaqToSave(current, timestamp)) {
                        tagsToSave[tag.id] = { id: tag.id, value: current.value, type: item.type, daq: tag.daq, timestamp: timestamp };
                    }
                    current.timestamp = timestamp;
                }
                current.changed = false;
            }
        }
        return tagsToSave;
    }

    /**
     * Return all Tags that use the object of the device
     * @param {*} deviceId
     * @param {*} objectId formatted object id
     */
    var _getObjectTags = function (deviceId, objectId) {
        return (requestItemsMap[deviceId] && requestItemsMap[deviceId][objectId]) || [];
    }

    var _isScaled = function (tag) {
        return !!tag.scale && ['linear', 'convertDateTime', 'convertTickTime', 'expression'].includes(tag.scale.mode);
    }

    /**
     * Clear local Tags value by set all to null
     */
    var _clearVarsValue = function () {
        for (let id in varsValue) {
            varsValue[id].value = null;
        }
        _emitValues(varsValue);
    }

    /**
     * Return formatted object id
     * @param {*} type
     * @param {*} instance
     */
    var _formatId = function (type, instance) {
        return type + '-' + instance;
    }

    /**
     * Return type and instance (numbers) from formatted id, null if it is not valid
     * @param {*} id
     */
    var _parseObjectId = function (id) {
        const tks = String(id).split('-');
        const type = parseInt(tks[0]), instance = parseInt(tks[1]);
        return Number.isNaN(type) || Number.isNaN(instance) ? null : { type, instance };
    }

    /**
     * To manage a overloading connection
     * @param {*} check
     */
    var _checkWorking = function (check) {
        if (check && working) {
            overloading++;
            logger.warn(`'${data.name}' working (connection || polling) overload! ${overloading}`);
            if (overloading < 3) {
                return false;
            }
            // every request has a deadline, so a stuck flag is a bug: release it instead of blocking forever
            logger.warn(`'${data.name}' working flag released after ${overloading} overloads`);
        }
        overloading = 0;
        working = check;
        return true;
    }

    /**
     * Start of a polling cycle. A running cycle is never doubled while its requests still settle:
     * a second one would only add load to a slow device. Without progress it is a bug: release it.
     */
    var _beginPolling = function () {
        if (working && pollingActive && performance.now() - lastProgress < apduTimeout * 3 + 5000) {
            overloading++;
            logger.warn(`'${data.name}' working (polling) overload! ${overloading}`);
            return false;
        }
        return _checkWorking(true);
    }

    /**
     * Emit Objects (Tags) in application
     * @param {*} values
     */
    var _emitValues = function (values) {
        events.emit('device-value:changed', { id: data.name, values: values });
    }

    /**
     * Emit status in application
     * @param {*} status
     */
    var _emitStatus = function (status) {
        lastStatus = status;
        events.emit('device-status:changed', { id: data.name, status: status });
    }

    var _getDeviceAddress = function (device) {
        if (!device) {
            return null;
        }
        return device.address || (device.sender ? device.sender.address : null) || null;
    }
}

module.exports = {
    init: function (settings) {
        // deviceCloseTimeout = settings.deviceCloseTimeout || 15000;
    },
    create: function (data, logger, events, manager, runtime) {
        if (!loadBacnetLib(manager)) return null;
        return new BACNETclient(data, logger, events, runtime);
    }
}

function loadBacnetLib(manager) {
    if (!bacnet) {
        // the plugin manager first: it resolves the installed plugin (and lets tests inject a mock)
        if (manager && typeof manager.require === 'function') { try { bacnet = manager.require('node-bacnet'); } catch { } }
        if (!bacnet) { try { bacnet = require('node-bacnet'); } catch { } }
    }
    return !!bacnet;
}
