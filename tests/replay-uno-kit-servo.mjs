// SPDX-License-Identifier: MIT
// Usage: node tests/replay-uno-kit-servo.mjs /path/to/avr8js firmware.hex [9|10]
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {createRequire} from 'node:module';
import {resolve} from 'node:path';

const [, , modulePath, hexPath, selectedPin = '9'] = process.argv;
assert(modulePath && hexPath && ['9', '10'].includes(selectedPin),
    'provide avr8js path, native servo HEX and optionally the signal pin');
const require = createRequire(import.meta.url);
const {CPU, avrInstruction, AVRUSART, usart0Config, AVRTimer,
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
new AVRTimer(cpu, timer1Config);
const serial = new AVRUSART(cpu, usart0Config, cpuFrequency);
const mask = selectedPin === '9' ? 2 : 4;
let highSince = null;
let otherOutputEdges = 0;
const pulses = [];
let output = '';
let succeeded = false;
portB.addListener((next, old) => {
    if ((next ^ old) & (6 ^ mask)) otherOutputEdges++;
    if (!((next ^ old) & mask)) return;
    if (next & mask) highSince = cpu.cycles;
    else if (highSince !== null) {
        pulses.push({start: highSince, end: cpu.cycles});
        highSince = null;
    }
});
serial.onByteTransmit = byte => {
    output += String.fromCharCode(byte);
    if (byte === 10) succeeded = /Servo stopped\r?\n|1700\r?\n0\r?\n/.test(output);
};
for (; cpu.cycles < 10000000 && !succeeded;) {
    avrInstruction(cpu);
    cpu.tick();
}
assert(succeeded, `PC=${cpu.pc.toString(16)} cycles=${cpu.cycles}: ${output}`);
assert.match(output, /1700/);
assert.equal(highSince, null, 'the last pulse returns to low');
assert.equal(otherOutputEdges, 0, 'only the selected output pulses');
assert.equal(cpu.data[timer1Config.TCCRA], 0, 'normal timer mode restored');
assert.equal(cpu.data[timer1Config.TCCRB], 2, 'the original prescaler is restored');
const us = cycles => cycles / (cpuFrequency / 1000000);
const widths = pulses.map(pulse => us(pulse.end - pulse.start));
for (const [expected, count] of [[1500, 5], [1300, 5], [1700, 7]]) {
    assert(widths.filter(width => Math.abs(width - expected) < 3).length >= count,
        `D${selectedPin} missing ${count} pulses of ${expected} µs: ${widths}`);
}
const periods = pulses.slice(1).map((pulse, index) => us(pulse.start - pulses[index].start));
assert(periods.every(period => Math.abs(period - 20000) < 3), `expected 20 ms frames: ${periods}`);
assert(us(cpu.cycles - pulses.at(-1).end) >= 60000, 'pulses stopped for at least 60 ms after detach');
process.stdout.write(output.trimEnd() + '\n');
