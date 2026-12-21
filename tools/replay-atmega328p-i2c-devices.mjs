#!/usr/bin/env node
// SPDX-License-Identifier: MIT
import assert from 'node:assert/strict';
import {readFile, readdir} from 'node:fs/promises';
import {createRequire} from 'node:module';
import {resolve} from 'node:path';
import {pathToFileURL} from 'node:url';

const [app, platform, device, file] = process.argv.slice(2);
const controllers = {uno: 'arduino_uno', nano: 'arduino_nano'};
const devices = ['ds1307', 'mcp23017', 'ds1621', 'adxl345', 'sht3x'];
assert.ok(file && Object.hasOwn(controllers, platform) && devices.includes(device),
    'Usage: node tools/replay-atmega328p-i2c-devices.mjs CRISPWRIGHT uno|nano DEVICE FIRMWARE.hex');

const {avrI2cReplayFactory, holdAvrI2cLine} =
    await import(pathToFileURL(resolve(app, 'scripts/lib/crisplib-avr-i2c-replay.mjs')));
const require = createRequire(resolve(app, 'package.json'));
const registry = pathToFileURL(require.resolve('bw-circuit-ui/model/parts-registry.js'));
const {registerSidecar} = await import(registry);
const sidecars = new URL('../parts-data/', registry);
for (const name of (await readdir(sidecars)).filter(name => name.endsWith('.json'))) {
    const part = JSON.parse(await readFile(new URL(name, sidecars)));
    if (part.kind) registerSidecar(part);
}
const fixture = JSON.parse(await readFile(resolve(app,
    'overlay/scratch-gui/static/code-examples', 'crisplib-' + device + '-bench.json')));
const controller = fixture.parts.find(part => part.id === 'uno');
assert.ok(controller, 'The fixture must have its authored Uno');
controller.id = 'avr';
controller.kind = controllers[platform];
for (const wire of fixture.wires) {
    for (const end of [wire.from, wire.to]) if (end.part === 'uno') end.part = 'avr';
}

const positive = /^SENSOR[ -]OK\r?\n/m;
const complete = /^SENSOR[ -](?:OK|ERROR)\r?\n/m;
const replay = avrI2cReplayFactory(await readFile(file, 'utf8'));

function writeFrame(frames, address, data) {
    const index = frames.findIndex(frame => frame.values[0] === address * 2 &&
        frame.values.slice(1).join(',') === data.join(','));
    assert.notEqual(index, -1, 'Missing write to 0x' + address.toString(16) + ' of ' + data);
    return index;
}

function readRegister(frames, address, register) {
    const read = frames[writeFrame(frames, address, [register]) + 1];
    assert.equal(read.values[0], address * 2 + 1);
    assert.equal(read.repeated, true);
    assert.deepEqual(read.ack, [...Array(read.values.length - 1).fill(0), 1]);
    return read.values.slice(1);
}

function checkPeripheral(frames) {
    switch (device) {
    case 'ds1307':
        writeFrame(frames, 0x68, [0, 0x59, 0x59, 0x23, 4, 0x28, 2, 0x24]);
        assert.deepEqual(readRegister(frames, 0x68, 0), [0, 0, 0, 5, 0x29, 2, 0x24]);
        break;
    case 'mcp23017': {
        writeFrame(frames, 0x20, [0x00, 0xfe]);
        writeFrame(frames, 0x20, [0x0c, 2]);
        const levels = frames.filter(frame => frame.values[0] === 0x41);
        assert.deepEqual(levels.map(frame => frame.values[1]), [3, 2]);
        assert.ok(levels.every(frame => frame.repeated));
        break;
    }
    case 'ds1621':
        writeFrame(frames, 0x48, [0xee]);
        assert.equal(readRegister(frames, 0x48, 0xac)[0] & 0x80, 0x80);
        assert.deepEqual(readRegister(frames, 0x48, 0xaa), [0xf5, 0x80]);
        writeFrame(frames, 0x48, [0x22]);
        break;
    case 'adxl345':
        writeFrame(frames, 0x53, [0x31, 0x0b]);
        writeFrame(frames, 0x53, [0x2d, 8]);
        assert.deepEqual(readRegister(frames, 0x53, 0x32), [64, 0, 128, 255, 0, 1]);
        break;
    case 'sht3x': {
        const send = frames[writeFrame(frames, 0x44, [0x24, 0])];
        const receive = frames.find(frame => frame.values[0] === 0x89);
        assert.equal(receive.repeated, false);
        assert.ok(receive.start - send.stop >= 15000, 'Wait at least 15 ms for the sample');
        assert.equal(receive.values.length, 7);
        assert.deepEqual(receive.ack, [0, 0, 0, 0, 0, 0, 1]);
        assert.deepEqual(frames.filter(frame => frame.ack[0]).map(frame => frame.values[0]), [0x8a]);
        break;
    }
    }
}

const coldBoots = Array.from({length: 2}, () => {
    const {board, output, frames} = replay(structuredClone(fixture), {complete, deadlineMs: 2000});
    assert.match(output, positive, JSON.stringify({output, frames}));
    checkPeripheral(frames);
    for (const pin of ['A5', 'A4']) assert.equal(board.readPin(pin), 1);
    return {frames: frames.length, repeatedStarts: frames.filter(frame => frame.repeated).length};
});
assert.deepEqual(coldBoots[0], coldBoots[1]);
const heldLines = ['A5', 'A4'].map(pin => {
    const data = structuredClone(fixture);
    holdAvrI2cLine(data, pin);
    const {board, output, frames} = replay(data, {complete, held: pin});
    assert.match(output, /^SENSOR[ -]ERROR\r?\n/m);
    assert.equal(board.readPin(pin), 0);
    assert.ok(frames.every(frame => frame.ack[0] !== 0), 'A device acknowledged the held bus');
    return pin;
});
console.log(JSON.stringify({device, platform, coldBoots, heldLines}));
