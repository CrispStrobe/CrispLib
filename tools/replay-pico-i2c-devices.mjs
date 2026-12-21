#!/usr/bin/env node
// SPDX-License-Identifier: MIT
import assert from 'node:assert/strict';
import {readFile, readdir} from 'node:fs/promises';
import {createRequire} from 'node:module';
import {resolve} from 'node:path';
import {pathToFileURL} from 'node:url';
import {checkPeripheral} from './lib/extended-i2c-receipt.mjs';

const [app, platform, device, file, only] = process.argv.slice(2);
const parts = {
    ds1307: {},
    mcp23017: {},
    ds1621: {temperature: -10.5},
    adxl345: {ax: 0.25, ay: -0.5, az: 1},
    sht3x: {temperature: -10.5, humidity: 50}
};
const scenarios = ['cold-boot-1', 'cold-boot-2', 'held-scl', 'held-sda'];
assert.ok(file && ['pico', 'pico2'].includes(platform) && Object.hasOwn(parts, device) &&
    (!only || scenarios.includes(only)),
    'Usage: node tools/replay-pico-i2c-devices.mjs CRISPWRIGHT pico|pico2 DEVICE FIRMWARE [CASE]');

const load = path => import(pathToFileURL(resolve(app, 'scripts/lib', path)));
const {picoWiredReplayFactory} = await load('crisplib-pico-wired-replay.mjs');
const {clockFrames} = await load('crisplib-i2c-trace.mjs');
const require = createRequire(resolve(app, 'package.json'));
const registry = pathToFileURL(require.resolve('bw-circuit-ui/model/parts-registry.js'));
const {registerSidecar} = await import(registry);
const sidecars = new URL('../parts-data/', registry);
for (const name of (await readdir(sidecars)).filter(name => name.endsWith('.json'))) {
    const part = JSON.parse(await readFile(new URL(name, sidecars)));
    if (part.kind) registerSidecar(part);
}

function fixture(held) {
    const levelShift = device === 'ds1307';
    const bench = {vcc: levelShift ? 5 : 3.3, parts: [], wires: []};
    const part = (id, kind, x, y, params = {}) => bench.parts.push({id, kind, x, y, params});
    const pin = endpoint => {
        const [part, terminal] = endpoint.split('.');
        return {part, terminal};
    };
    const wire = (a, b) => bench.wires.push({id: a + '-' + b, from: pin(a), to: pin(b)});
    part('VCC', 'vcc', 310, 80);
    part('GND', 'gnd', 310, 350);
    part('pico', 'pi_pico', 130, 205, platform === 'pico2' ? {variant: 'pico2'} : {});
    part(device, device, 465, 205, parts[device]);
    const vcc = 'VCC.vcc';
    const ground = 'GND.gnd';
    let picoSupply = vcc;
    if (levelShift) {
        part('supply3v3', 'battery', 130, 80, {volts: 3.3});
        part('level', 'level_shifter4', 310, 205);
        picoSupply = 'supply3v3.pos';
        wire('supply3v3.neg', ground);
        wire(picoSupply, 'level.lv');
        wire(vcc, 'level.hv');
        wire(ground, 'level.gnd');
    }
    wire(picoSupply, 'pico.3v3');
    wire(ground, 'pico.gnd_1');
    wire(vcc, device + '.vcc');
    wire(ground, device + '.gnd');
    for (const [signal, gpio, channel] of [['scl', 'gp5', 1], ['sda', 'gp4', 2]]) {
        const controller = 'pico.' + gpio;
        const target = device + '.' + signal;
        const pull = 'pull-' + signal;
        part(pull, 'resistor', 410, 110 + channel * 35, {ohms: 4700});
        wire(vcc, pull + '.a');
        wire(pull + '.b', target);
        if (levelShift) {
            wire(controller, 'level.lv' + channel);
            wire('level.hv' + channel, target);
        } else wire(controller, target);
    }
    if (device === 'mcp23017' || device === 'ds1621')
        for (const addr of ['a0', 'a1', 'a2']) wire(ground, device + '.' + addr);
    if (device === 'adxl345') {
        wire(vcc, device + '.cs');
        wire(ground, device + '.sdo');
    }
    if (device === 'sht3x') {
        wire(vcc, device + '.nreset');
        wire(ground, device + '.addr');
    }
    if (device === 'mcp23017') {
        part('load', 'resistor', 600, 170, {ohms: 1000000});
        part('limit', 'resistor', 600, 225, {ohms: 1000});
        part('led', 'led', 670, 225, {color: 'green'});
        wire(vcc, device + '.reset');
        wire(device + '.gpa1', 'load.a');
        wire('load.b', ground);
        wire(device + '.gpa0', 'limit.a');
        wire('limit.b', 'led.anode');
        wire('led.cathode', ground);
    }
    if (held) {
        part('hold', 'switch', 190, 325);
        wire('pico.' + held.toLowerCase(), 'hold.a');
        wire('hold.b', ground);
    }
    return bench;
}

const complete = /^SENSOR[ -](OK|ERROR)\r?\n/m;
const pins = ['GP5', 'GP4'];
const replay = await picoWiredReplayFactory(await readFile(file), platform);
const receipts = {};
for (const scenario of only ? [only] : scenarios) {
    const held = {'held-scl': 'GP5', 'held-sda': 'GP4'}[scenario];
    const trace = [];
    const {board, output} = await replay(fixture(held), {
        complete, deadlineMs: 2000,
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
