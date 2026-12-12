// SPDX-License-Identifier: MIT
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {pathToFileURL} from 'node:url';
import {createRequire} from 'node:module';
import path from 'node:path';

const [engine, wasmLoader, image, mode = 'pilot'] = process.argv.slice(2);
assert.ok(engine && wasmLoader && image && ['pilot', 'gpio', 'motor'].includes(mode),
    'Usage: node replay.mjs BW_BOARD_CHECKOUT EMU8051_JS FIRMWARE.ihx [pilot|gpio|motor]');
const {BoardImpl} = await import(pathToFileURL(path.resolve(engine, 'src/board.js')));
const {createEmu8051Adapter} = await import(pathToFileURL(path.resolve(engine, 'src/emu8051-adapter.js')));
const createCore = createRequire(import.meta.url)(path.resolve(wasmLoader));
const wasmBinary = readFileSync(path.join(path.dirname(wasmLoader), 'emu8051.wasm'));
const wasm = await createCore({wasmBinary});
const board = new BoardImpl(5);
const part = (id, kind, terminals, params = {}) => ({id, kind, terminals, params});
const net = (id, ...contacts) => ({id, terminals: contacts.map(([part, terminal]) => ({part, terminal}))});
function buttonBench() {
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
}

async function motorBench() {
    const {registerAllDevices} = await import(pathToFileURL(path.resolve(engine, 'src/register-all.js')));
    registerAllDevices();
    board.setNetlist([
        part('VCC', 'vcc', ['vcc']),
        part('GND', 'gnd', ['gnd']),
        part('MCU', 'mcu', ['P1.4', 'P1.5', 'P1.6']),
        part('bridge', 'h_bridge', ['vcc', 'gnd', 'en1', 'in1', 'in2', 'out1', 'out2', 'en2', 'in3', 'in4', 'out3', 'out4']),
        part('motor', 'dc_motor', ['a', 'b'], {J: 0.00001, friction: 0.0002})
    ], [
        net('supply', ['VCC', 'vcc'], ['bridge', 'vcc']),
        net('ground', ['GND', 'gnd'], ['bridge', 'gnd'], ['bridge', 'en2'], ['bridge', 'in3'], ['bridge', 'in4']),
        net('enable', ['MCU', 'P1.6'], ['bridge', 'en1']),
        net('first', ['MCU', 'P1.4'], ['bridge', 'in1']),
        net('second', ['MCU', 'P1.5'], ['bridge', 'in2']),
        net('outA', ['bridge', 'out1'], ['motor', 'a']),
        net('outB', ['bridge', 'out2'], ['motor', 'b'])
    ]);
}

if (mode === 'motor') await motorBench();
else buttonBench();
board.setPower(true);
const adapter = createEmu8051Adapter(wasm, {fosc: 22118400, vcc: 5, ports: [1], part: 'stc89c52rc'});
adapter.attachBoard(board);
adapter.loadHex(readFileSync(image, 'utf8'));
const run = ms => adapter.runNs(ms * 1_000_000);

function checkButton(label, input, output) {
    const volts = board.readAnalog('P1.0');
    const light = board.ledBrightnessNow('led');
    console.log(`${label}: button ${volts.toFixed(3)} V, LED ${(light * 20).toFixed(3)} mA`);
    assert.ok(input ? volts < 0.8 : volts > 2.0);
    assert.equal(light > 0.1, output);
}

if (mode === 'motor') {
    const phases = [];
    let serial = '';
    let fastest = 0, slowest = 0;
    const levels = () => ['P1.6', 'P1.4', 'P1.5'].reduce((sum, pin) => sum * 2 + board.readPin(pin), 0);
    let previous = levels();
    let initialized = false;
    board.onChange(({type}) => {
        if (type !== 'pin') return;
        const next = levels();
        if (initialized && ((previous ^ next) & 3))
            assert.equal(previous & 4, 0, 'Direction changed while enable was high');
        if (next === 0) initialized = true;
        previous = next;
    });
    adapter.onSerial(byte => { serial += String.fromCharCode(byte); });
    for (let ms = 0; ms < 1500 && !/MOTOR[ _](?:OK|ERROR)/.test(serial); ms++) {
        run(1);
        const pins = levels();
        if (pins !== phases.at(-1)?.[0]) phases.push([pins, ms]);
        const speed = board.getDeviceState('motor').velocity;
        fastest = Math.max(fastest, speed);
        slowest = Math.min(slowest, speed);
    }
    const result = {phases, fastest, slowest, serial};
    console.log(JSON.stringify(result));
    assert.match(serial, /MOTOR[ _]OK/);
    const firstCoast = phases.findIndex(([levels]) => levels === 0);
    assert.ok(firstCoast >= 0);
    assert.deepEqual(phases.slice(firstCoast).filter(([levels]) => levels & 4).map(([levels]) => levels), [6, 5, 4]);
    const timing = phases.slice(firstCoast).map(([levels, at], index) => levels & 4 ? phases[firstCoast + index + 1][1] - at : 0)
        .filter(duration => duration > 0);
    assert.equal(timing.length, 3);
    for (const [index, requested] of [250, 260, 120].entries())
        assert.ok(Math.abs(timing[index] - requested) <= requested / 10, JSON.stringify(timing));
    console.log(`Motor forward, reverse and brake: ${timing.join(' / ')} ms`);
    assert.ok(fastest > 1 && slowest < -1);
    assert.equal(phases.at(-1)[0], 0);
    board.setPower(false);
    assert.equal(board.readPin('P1.6'), 0);
} else {
    const maxSettle = mode === 'pilot' ? 8 : 125;
    function settle(label, pressed) {
        let elapsed = 2;
        while ((board.ledBrightnessNow('led') > 0.1) !== pressed && elapsed < maxSettle) {
            run(1);
            ++elapsed;
        }
        checkButton(`${label} at ${elapsed} ms`, pressed, pressed);
    }
    run(10);
    checkButton('reset', false, false);
    board.setControl('button', 1);
    run(2);
    checkButton('short press', true, false);
    settle('debounced press', true);
    board.setControl('button', 0);
    run(2);
    checkButton('short release', false, true);
    settle('debounced release', false);
}
