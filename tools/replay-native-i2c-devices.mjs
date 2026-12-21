#!/usr/bin/env node
// SPDX-License-Identifier: MIT
import assert from 'node:assert/strict';
import {readFile, readdir} from 'node:fs/promises';
import {createRequire} from 'node:module';
import {resolve} from 'node:path';
import {pathToFileURL} from 'node:url';
import {extendedI2cDevices, extendedI2cFixture, extendedI2cTargets} from './lib/extended-i2c-fixtures.mjs';
import {checkPeripheral} from './lib/extended-i2c-receipt.mjs';

const [app, platform, device, file, only] = process.argv.slice(2);
const scenarios = ['cold-boot-1', 'cold-boot-2', 'held-scl', 'held-sda'];
assert.ok(file && Object.hasOwn(extendedI2cTargets, platform) && Object.hasOwn(extendedI2cDevices, device) &&
    (!only || scenarios.includes(only)),
    'Usage: node tools/replay-native-i2c-devices.mjs CRISPWRIGHT CHIP DEVICE FIRMWARE [CASE]');

const stm32 = platform.startsWith('stm32');
const microbit = platform === 'microbit-v2';
const [scl, sda] = microbit ? ['p0', 'p1'] : stm32 ? ['pa0', 'pa1'] : ['gp5', 'gp4'];
const pins = [scl.toUpperCase(), sda.toUpperCase()];
const load = path => import(pathToFileURL(resolve(app, 'scripts/lib', path)));
const firmware = await readFile(file);
let replay;
if (microbit) {
    const {microbitWiredReplayFactory} = await load('crisplib-microbit-wired-replay.mjs');
    replay = await microbitWiredReplayFactory(firmware);
} else if (stm32) {
    const {stm32WiredReplayFactory} = await load('crisplib-stm32-wired-replay.mjs');
    replay = stm32WiredReplayFactory(platform, firmware);
} else {
    const {picoWiredReplayFactory} = await load('crisplib-pico-wired-replay.mjs');
    replay = await picoWiredReplayFactory(firmware, platform);
}
const {clockFrames} = await load('crisplib-i2c-trace.mjs');
const require = createRequire(resolve(app, 'package.json'));
const registry = pathToFileURL(require.resolve('bw-circuit-ui/model/parts-registry.js'));
const {registerSidecar} = await import(registry);
const sidecars = new URL('../parts-data/', registry);
for (const name of (await readdir(sidecars)).filter(name => name.endsWith('.json'))) {
    const part = JSON.parse(await readFile(new URL(name, sidecars)));
    if (part.kind) registerSidecar(part);
}

const complete = /^SENSOR[ -](OK|ERROR)\r?\n/m;
const receipts = {};
for (const scenario of only ? [only] : scenarios) {
    const held = {'held-scl': pins[0], 'held-sda': pins[1]}[scenario];
    const trace = [];
    const {board, output} = await replay(extendedI2cFixture(platform, device, held), {
        complete, wiredPins: pins, deadlineMs: 2000,
        configure: board => { if (held) board.setControl('hold', 1); },
        observe: board => {
            const sample = () => {
                const [scl, sda] = pins.map(pin => board.readPin(pin));
                const time = Number(board.getTime()) / 1000;
                const prev = trace.at(-1);
                if (prev?.time === 0 && time === 0) trace[0] = {scl, sda, time};
                else if (!prev || scl !== prev.scl || sda !== prev.sda) trace.push({scl, sda, time});
            };
            sample();
            return (name, mode, high) => {
                if (!pins.includes(name.toUpperCase())) return;
                assert.ok(mode !== 'pushpull' || !high, 'Drove I²C ' + name + ' high');
                sample();
            };
        }
    });
    const frames = clockFrames(trace, true);
    assert.match(output, held ? /^SENSOR[ -]ERROR\r?\n/m : /^SENSOR[ -]OK\r?\n/m,
        JSON.stringify({output, frames}));
    for (const pin of pins) assert.equal(board.readPin(pin), pin === held ? 0 : 1);
    const states = board.getPinStates().filter(({pin}) => pins.includes(pin.toUpperCase()));
    assert.equal(states.length, pins.length);
    assert.ok(states.every(({mode}) => mode === 'input'), JSON.stringify(states));
    if (held) assert.ok(frames.every(frame => frame.ack[0] !== 0), 'A device acknowledged the held bus');
    else {
        checkPeripheral(device, frames, {rtcSnapshot: true});
        if (device === 'ds1307') {
            for (const [prefix, volts] of [['lv', 3.3], ['hv', 5]]) {
                for (const channel of [1, 2]) {
                    const terminal = prefix + channel;
                    const net = board.nets.find(({terminals}) => terminals.some(pin =>
                        pin.part === 'level' && pin.terminal === terminal));
                    assert.ok(net && Math.abs(board.nodeVoltage(net.id) - volts) < 0.02, terminal);
                }
            }
        }
    }
    receipts[scenario] = {output: output.trim(), frameCount: frames.length,
        repeatedStarts: frames.filter(frame => frame.repeated).length};
}
if (!only) assert.deepEqual(receipts['cold-boot-1'], receipts['cold-boot-2']);
console.log(JSON.stringify({device, platform, receipts}));
