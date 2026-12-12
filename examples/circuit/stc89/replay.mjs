// SPDX-License-Identifier: MIT
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {pathToFileURL} from 'node:url';
import {createRequire} from 'node:module';
import path from 'node:path';

const [engine, wasmLoader, image] = process.argv.slice(2);
assert.ok(engine && wasmLoader && image,
    'Usage: node replay.mjs BW_BOARD_CHECKOUT EMU8051_JS FIRMWARE.ihx');
const {BoardImpl} = await import(pathToFileURL(path.resolve(engine, 'src/board.js')));
const {createEmu8051Adapter} = await import(pathToFileURL(path.resolve(engine, 'src/emu8051-adapter.js')));
const createCore = createRequire(import.meta.url)(path.resolve(wasmLoader));
const wasmBinary = readFileSync(path.join(path.dirname(wasmLoader), 'emu8051.wasm'));
const wasm = await createCore({wasmBinary});
const board = new BoardImpl(5);
const part = (id, kind, terminals, params = {}) => ({id, kind, terminals, params});
const net = (id, ...contacts) => ({id, terminals: contacts.map(([part, terminal]) => ({part, terminal}))});
board.setNetlist([
    part('VCC', 'vcc', ['vcc']),
    part('GND', 'gnd', ['gnd']),
    part('MCU', 'mcu', ['P1.0', 'P1.7']),
    part('pullup', 'resistor', ['a', 'b'], {ohms: 10000}),
    part('limit', 'resistor', ['a', 'b'], {ohms: 330}),
    part('button', 'button', ['a', 'b']),
    part('led', 'led', ['anode', 'cathode'], {vForward: 2})
], [
    net('supply', ['VCC', 'vcc'], ['pullup', 'a'], ['limit', 'a']),
    net('ground', ['GND', 'gnd'], ['button', 'b']),
    net('input', ['MCU', 'P1.0'], ['pullup', 'b'], ['button', 'a']),
    net('light', ['limit', 'b'], ['led', 'anode']),
    net('sink', ['led', 'cathode'], ['MCU', 'P1.7'])
]);
board.setPower(true);
const adapter = createEmu8051Adapter(wasm, {fosc: 22118400, vcc: 5, ports: [1], part: 'stc89c52rc'});
adapter.attachBoard(board);
adapter.loadHex(readFileSync(image, 'utf8'));
const run = ms => adapter.runNs(ms * 1_000_000);
const check = (label, input, output) => {
    const volts = board.readAnalog('P1.0');
    const light = board.ledBrightnessNow('led');
    console.log(`${label}: button ${volts.toFixed(3)} V, LED ${(light * 20).toFixed(3)} mA`);
    assert.equal(volts < 0.8, input);
    assert.equal(light > 0.1, output);
};
run(10);
check('reset', false, false);
board.setControl('button', 1);
run(2);
check('short press', true, false);
run(6);
check('debounced press', true, true);
board.setControl('button', 0);
run(2);
check('short release', false, true);
run(6);
check('debounced release', false, false);
