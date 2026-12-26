'use strict';

/**
 * BacnetDeviceSimulator in its own process: it keeps answering while the event loop of the
 * test process is blocked, like a real device does.
 */

const { fork } = require('node:child_process');

if (require.main === module) {
    const { BacnetDeviceSimulator } = require('./bacnetDeviceSimulator');
    const sim = new BacnetDeviceSimulator(JSON.parse(process.argv[2]));
    sim.start().then((port) => process.send({ port }));
    process.on('message', () => process.send({ stats: sim.stats }));
    process.on('disconnect', () => process.exit(0));
}

function startSimulatorProcess(options) {
    return new Promise((resolve, reject) => {
        const child = fork(__filename, [JSON.stringify(options || {})]);
        child.once('error', reject);
        child.once('message', ({ port }) => resolve({
            port,
            deviceId: options.deviceId,
            stats: () => new Promise((res) => { child.once('message', (m) => res(m.stats)); child.send('stats'); }),
            stop: () => new Promise((res) => { child.once('exit', res); child.kill(); })
        }));
    });
}

module.exports = { startSimulatorProcess };
