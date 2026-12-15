#!/usr/bin/env node
// SPDX-License-Identifier: MIT
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {createRequire} from 'node:module';
import {resolve} from 'node:path';

const [hexPath, avr8jsManifest, polarity, holdArg = '100'] = process.argv.slice(2);
assert.ok(hexPath && avr8jsManifest && ['cathode', 'anode'].includes(polarity),
    'Usage: node tools/test-uno-kit-rgb-avr.mjs FIRMWARE.hex /path/to/avr8js/package.json cathode|anode [hold-ms]');
const holdMs = Number(holdArg);
assert.ok(Number.isInteger(holdMs) && holdMs >= 100 && holdMs <= 1000, 'Use a hold of 100 to 1000 ms');
const {CPU, avrInstruction, AVRIOPort, portDConfig, AVRTimer, timer0Config, timer1Config, timer2Config} =
    createRequire(resolve(avr8jsManifest))(resolve(avr8jsManifest, '..'));
const flash = new Uint16Array(0x4000);
let baseAddress = 0;
for (const line of readFileSync(hexPath, 'utf8').trim().split(/\r?\n/)) {
    assert.match(line, /^:[\da-f]+$/i, 'Invalid Intel HEX record');
    const record = Buffer.from(line.slice(1), 'hex');
    const [length, addressHigh, addressLow, type] = record;
    assert.equal(record.length, length + 5, 'Invalid Intel HEX record length');
    assert.equal(record.reduce((sum, byte) => sum + byte, 0) & 255, 0, 'Invalid Intel HEX checksum');
    if (type === 2 || type === 4) {
        baseAddress = record.readUInt16BE(4) * (type === 2 ? 16 : 65536);
    } else if (type === 0) {
        const start = baseAddress + (addressHigh << 8) + addressLow;
        assert.ok(start + length <= flash.byteLength, 'Image exceeds ATmega328P flash');
        for (let cursor = 0; cursor < length; cursor++) {
            const address = start + cursor;
            flash[address >> 1] |= record[cursor + 4] << ((address & 1) * 8);
        }
    }
}

const cpu = new CPU(flash);
const portD = new AVRIOPort(cpu, portDConfig);
new AVRTimer(cpu, timer0Config);
new AVRTimer(cpu, timer1Config);
new AVRTimer(cpu, timer2Config);

const cyclesPerMs = 16_000;
const channels = [
    {name: 'R/D6', mask: 1 << 6, edges: []},
    {name: 'G/D5', mask: 1 << 5, edges: []},
    {name: 'B/D3', mask: 1 << 3, edges: []},
];
const activeHigh = polarity === 'cathode';
portD.addListener((value, previous) => {
    for (const {mask, edges} of channels) {
        if ((value ^ previous) & mask) {
            edges.push({cycle: cpu.cycles, active: Boolean(value & mask) === activeHigh});
        }
    }
});

const windows = [
    {name: 'full brightness', start: 20, end: 80, values: [64, 128, 255]},
    {name: 'half brightness', start: holdMs + 20, end: holdMs + 80, values: [32, 64, 128]},
    {name: 'clear', start: 2 * holdMs + 20, end: 2 * holdMs + 40, values: [0, 0, 0]},
];
const endCycle = windows.at(-1).end * cyclesPerMs;
while (cpu.cycles < endCycle) {
    avrInstruction(cpu);
    cpu.tick();
}

const outputMask = channels.reduce((mask, channel) => mask | channel.mask, 0);
assert.equal(cpu.data[portDConfig.DDR] & outputMask, outputMask, 'The RGB pins must remain configured as outputs');

function measure(edges, start, end) {
    let active = !activeHigh;
    let activeCycles = 0;
    let previous = start;
    const activeStarts = [];
    let transitions = 0;
    for (const edge of edges) {
        if (edge.cycle >= end) break;
        if (edge.cycle >= start) {
            if (active) activeCycles += edge.cycle - previous;
            if (edge.active) activeStarts.push(edge.cycle);
            previous = edge.cycle;
            transitions++;
        }
        active = edge.active;
    }
    if (active) activeCycles += end - previous;
    return {
        duty: activeCycles / (end - start),
        periods: activeStarts.slice(1).map((cycle, index) => cycle - activeStarts[index]),
        transitions,
    };
}

for (const {name, start, end, values} of windows) {
    const summary = channels.map((channel, index) => {
        const {duty, periods, transitions} = measure(channel.edges, start * cyclesPerMs, end * cyclesPerMs);
        const expected = values[index] / 255;
        const percent = (100 * duty).toFixed(1);
        const context = channel.name + ' ' + name;
        if (expected === 0 || expected === 1) {
            assert.equal(transitions, 0, context + ' must hold its endpoint level');
            assert.equal(duty, expected, context + ' has the wrong endpoint level');
            return channel.name + ' ' + percent + '%';
        }
        assert.ok(Math.abs(duty - expected) < 0.025,
            context + ' expected ' + (100 * expected).toFixed(1) + '%, measured ' + percent + '%');
        // Arduino Timer0 fast PWM runs near 976 Hz. Phase-correct PWM runs near 490 Hz.
        assert.ok(periods.length >= 20, context + ' should contain at least 20 PWM periods');
        const periodMatches = target => periods.every(cycles => Math.abs(cycles - target) < 400);
        assert.ok(periodMatches(32_640) || (channel.name !== 'B/D3' && periodMatches(16_384)),
            context + ' has an unexpected PWM period');
        const hz = Math.round(1000 * cyclesPerMs * periods.length / periods.reduce((a, b) => a + b, 0));
        return channel.name + ' ' + percent + '% at ' + hz + ' Hz';
    });
    console.log(polarity + ' ' + name + ' — ' + summary.join(', '));
}
