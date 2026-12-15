// SPDX-License-Identifier: MIT
// Usage: node tests/replay-arduino-uno-servo.mjs /path/to/avr8js uno-sg90-smoke.hex
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {createRequire} from 'node:module';
import {resolve} from 'node:path';

const [, , modulePath, hexPath] = process.argv;
assert(modulePath && hexPath, 'provide avr8js path and the Uno SG90 smoke sketch HEX');
const require = createRequire(import.meta.url);
const {CPU, avrInstruction, AVRUSART, usart0Config, AVRTimer, timer0Config,
    timer1Config, AVRIOPort, portBConfig} = require(resolve(modulePath));
const cpuFrequency = 16000000;

const program = new Uint16Array(16384);
const flash = new Uint8Array(program.buffer);
let base = 0;
for (const line of readFileSync(hexPath, 'ascii').trim().split(/\r?\n/)) {
    assert(line.startsWith(':'), 'expected an Intel HEX record');
    const record = Buffer.from(line.slice(1), 'hex');
    const size = record[0];
    assert.equal(record.length, size + 5);
    assert.equal(record.reduce((sum, byte) => sum + byte, 0) & 255, 0);
    if (record[3] === 0) flash.set(record.subarray(4, 4 + size), base + record.readUInt16BE(1));
    if (record[3] === 2) base = record.readUInt16BE(4) * 16;
    if (record[3] === 4) base = record.readUInt16BE(4) * 65536;
}

const cpu = new CPU(program);
const portB = new AVRIOPort(cpu, portBConfig);
new AVRTimer(cpu, timer0Config);
new AVRTimer(cpu, timer1Config);
const serial = new AVRUSART(cpu, usart0Config, cpuFrequency);
const starts = [null, null];
const pulses = [[], []];
const lines = [];
let line = '';
portB.addListener((next, old) => {
    for (let bit = 0; bit < 2; bit++) {
        const mask = 1 << bit;
        if (!((next ^ old) & mask)) continue;
        if (next & mask) starts[bit] = cpu.cycles;
        else if (starts[bit] !== null) {
            pulses[bit].push({start: starts[bit], end: cpu.cycles});
            starts[bit] = null;
        }
    }
});
serial.onByteTransmit = byte => {
    if (byte === 10) {
        lines.push(line.trim());
        line = '';
    } else line += String.fromCharCode(byte);
};
for (; cpu.cycles < 12000000 && !lines.length;) {
    avrInstruction(cpu);
    cpu.tick();
}
assert.deepEqual(lines, ['SG90 smoke passed']);
assert.deepEqual(starts, [null, null], 'detach leaves both signal pins low');
const [pin8, pin9] = pulses;
const microseconds = cycles => cycles / (cpuFrequency / 1000000);
const widths = list => list.map(pulse => microseconds(pulse.end - pulse.start));
const widths9 = widths(pin9);
for (const expected of [1500, 1000, 1253, 1477, 1669]) {
    assert(widths9.some(width => Math.abs(width - expected) < 20), `D9 missing ${expected} µs pulse: ${widths9}`);
}
assert(widths(pin8).some(width => Math.abs(width - 1477) < 20), 'D8 resumes centered calibrated pulses');
assert(widths9.at(-1) < 100, 'detach interrupted the active D9 pulse');
assert(microseconds(pin8[0].start - pin9.at(-1).end) >= 40000, 'D9 stayed quiet before reattach on D8');
const refresh = pin9.slice(1).map((pulse, index) => microseconds(pulse.start - pin9[index].start));
assert(refresh.some(period => Math.abs(period - 20000) < 30), '20 ms refresh was observed on D9');
process.stdout.write(`${lines[0]}\n`);
