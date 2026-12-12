// SPDX-License-Identifier: MIT
import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import path from 'node:path';
import {pathToFileURL} from 'node:url';

const [engine, loader, output] = process.argv.slice(2);
assert.ok(engine && loader && output,
    'Usage: node replay.mjs BW_BOARD_CHECKOUT LABWIRED_WASM_JS FIRMWARE_DIRECTORY');
const source = name => import(pathToFileURL(path.resolve(engine, 'src', name)));
const [{BoardImpl}, {registerAllDevices}, {createDebugTarget}, wasm] = await Promise.all([
    source('board.js'), source('register-all.js'), source('debug-target-factory.js'),
    import(pathToFileURL(path.resolve(loader)))
]);
wasm.initSync({module: await readFile(path.join(path.dirname(loader), 'labwired_wasm_bg.wasm'))});
registerAllDevices();
const part = (id, kind, terminals, params = {}) => ({id, kind, terminals, params});
const net = (id, ...contacts) => ({id, terminals: contacts.map(([part, terminal]) => ({part, terminal}))});
const controller = part('mcu', 'microbit_breakout', ['p0', 'p1', 'p2', 'p8', 'p12', 'p16',
    '3v_l', 'gnd_l', '3v_r', 'gnd_r']);
const ground = part('ground', 'gnd', ['gnd']);

async function runFixture(label, parts, nets, exercise) {
    const board = new BoardImpl(3.3);
    board.setNetlist([controller, ground, ...parts], nets);
    board.setPower(true);
    const firmware = await readFile(path.join(output, `${label}.elf`)).catch(error => {
        if (error.code !== 'ENOENT') throw error;
        return readFile(path.join(output, `${label}.bin`));
    });
    const {adapter, refusals} = await createDebugTarget('labwired', {
        wasm, board, firmware, firmwareAddress: 0, chipKind: 'microbit_v2'
    });
    try {
        assert.deepEqual(refusals, []);
        await exercise(board, milliseconds => {
            // Publish a firmware pin-mode change before the next button poll.
            for (let ns = milliseconds * 1_000_000; ns > 0; ns -= 200_000)
                adapter.advanceNs(Math.min(ns, 200_000));
        }, adapter);
    } finally {
        board.setPower(false);
        adapter.sim.free();
    }
}

await runFixture('button-led', [
    part('button', 'button', ['a', 'b']),
    part('resistor', 'resistor', ['a', 'b'], {ohms: 330}),
    part('led', 'led', ['anode', 'cathode'], {vForward: 2})
], [
    net('ground', ['ground', 'gnd'], ['mcu', 'gnd_l'], ['button', 'b'], ['led', 'cathode']),
    net('input', ['mcu', 'p0'], ['button', 'a']),
    net('output', ['mcu', 'p16'], ['resistor', 'a']),
    net('led', ['resistor', 'b'], ['led', 'anode'])
], (board, run) => {
    const check = (input, light) => {
        assert.equal(board.readPin('p0'), input);
        assert.equal(board.ledBrightnessNow('led') > 0.1, light);
    };
    run(10);
    check(1, false);
    board.setControl('button', 1);
    run(2);
    check(0, false);
    run(28);
    check(0, true);
    const ledMilliamps = board.ledBrightnessNow('led') * 20;
    board.setControl('button', 0);
    run(2);
    check(1, true);
    run(28);
    check(1, false);
    console.log(`Button debounce and LED: ${ledMilliamps.toFixed(3)} mA when pressed`);
});

const motorParts = [
    part('supply', 'battery', ['pos', 'neg'], {volts: 5, rInternal: 0.1}),
    part('pulldown', 'resistor', ['a', 'b'], {ohms: 10000}),
    part('bridge', 'h_bridge', ['vcc', 'gnd', 'en1', 'in1', 'in2', 'out1', 'out2', 'en2', 'in3', 'in4', 'out3', 'out4']),
    part('motor', 'dc_motor', ['a', 'b'], {J: 0.00001, friction: 0.0002})
];
const motorNets = [
    net('ground', ['ground', 'gnd'], ['mcu', 'gnd_l'], ['supply', 'neg'], ['pulldown', 'b'],
        ['bridge', 'gnd'], ['bridge', 'en2'], ['bridge', 'in3'], ['bridge', 'in4']),
    net('motor-power', ['supply', 'pos'], ['bridge', 'vcc']),
    net('enable', ['mcu', 'p8'], ['bridge', 'en1'], ['pulldown', 'a']),
    net('first', ['mcu', 'p12'], ['bridge', 'in1']),
    net('second', ['mcu', 'p16'], ['bridge', 'in2']),
    net('outA', ['bridge', 'out1'], ['motor', 'a']),
    net('outB', ['bridge', 'out2'], ['motor', 'b'])
];

async function replayMotor(resetUnderLoad) {
    await runFixture('l293d', motorParts, motorNets, (board, run, adapter) => {
        const state = () => ['p8', 'p12', 'p16'].reduce((sum, pin) => sum * 2 + board.readPin(pin), 0);
        const phases = [[state(), 0]];
        let fastest = 0, slowest = 0;
        assert.equal(state(), 0);
        board.onChange(({type}) => {
            if (type !== 'pin') return;
            const before = phases.at(-1)[0];
            const after = state();
            if ((before ^ after) & 3)
                assert.equal(before & 4, 0, 'Enable must be low while changing direction');
            if (before !== after)
                phases.push([after, Number(board.getTime()) / 1e6]);
        });
        for (let ms = 0; ms < 450; ms++) {
            run(1);
            if (resetUnderLoad && state() === 6) {
                const runningMachine = adapter.sim;
                adapter.resetToProgram();
                runningMachine.free();
                assert.equal(state(), 0, 'Reset must release enable and direction outputs');
                console.log('Reset under forward drive returned the bridge to coast');
                return;
            }
            const speed = board.getDeviceState('motor').velocity;
            fastest = Math.max(speed, fastest);
            slowest = Math.min(speed, slowest);
        }
        const enabled = phases.filter(([levels]) => levels & 4);
        assert.equal(resetUnderLoad, false, 'Forward drive must be reached before reset');
        assert.deepEqual(enabled.map(([levels]) => levels), [6, 5, 4], JSON.stringify(phases));
        const timing = enabled.map(phase => phases[phases.indexOf(phase) + 1][1] - phase[1]);
        for (const [i, expected] of [120, 130, 70].entries())
            assert.ok(Math.abs(timing[i] - expected) < 1, JSON.stringify(phases));
        assert.ok(fastest > 1 && slowest < -1);
        assert.equal(state(), 0);
        console.log(JSON.stringify({timing, fastest, slowest}));
    });
}

await replayMotor(false);
await replayMotor(true);
