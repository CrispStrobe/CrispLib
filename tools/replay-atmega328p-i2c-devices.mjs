#!/usr/bin/env node
// SPDX-License-Identifier: MIT
import assert from 'node:assert/strict';
import {readFile, readdir} from 'node:fs/promises';
import {createRequire} from 'node:module';
import {resolve} from 'node:path';
import {pathToFileURL} from 'node:url';
import {checkPeripheral} from './lib/extended-i2c-receipt.mjs';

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

const coldBoots = Array.from({length: 2}, () => {
    const {board, output, frames} = replay(structuredClone(fixture), {complete, deadlineMs: 2000});
    assert.match(output, positive, JSON.stringify({output, frames}));
    checkPeripheral(device, frames);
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
