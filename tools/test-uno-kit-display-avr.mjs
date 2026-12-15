#!/usr/bin/env node
// SPDX-License-Identifier: MIT
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {createRequire} from 'node:module';
import {resolve} from 'node:path';

const [hexPath, avr8jsManifest] = process.argv.slice(2);
assert.ok(hexPath && avr8jsManifest, 'Usage: node tools/test-uno-kit-display-avr.mjs FIRMWARE.hex /path/to/avr8js/package.json');
const {
    CPU, avrInstruction, AVRIOPort, portBConfig, portDConfig, AVRTimer, timer1Config,
    AVRUSART, usart0Config,
} = createRequire(resolve(avr8jsManifest))(resolve(avr8jsManifest, '..'));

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
const shiftPort = new AVRIOPort(cpu, portBConfig);
const digitPort = new AVRIOPort(cpu, portDConfig);
new AVRTimer(cpu, timer1Config);
new AVRUSART(cpu, usart0Config, 16_000_000);
const dataPin = 1;
const latchPin = 2;
const clockPin = 4;
const digitMask = 15;
let selected = 0;
let bits = 0;
let shifted = 0;
let latched = 0;
let startCycle = 0;
const scans = [];

shiftPort.addListener((value, previous) => {
    const rising = value & ~previous;
    if ((rising & clockPin) && !(value & latchPin)) {
        shifted = ((shifted << 1) | Number(Boolean(value & dataPin))) & 255;
        bits++;
    }
    if ((rising & latchPin) && bits) {
        assert.equal(bits, 8, 'The 74HC595 must latch exactly eight bits');
        assert.equal(selected, 0, 'Blank every digit before latching new segment data');
        latched = shifted;
        bits = 0;
    }
});

digitPort.addListener(value => {
    const next = (value >> 2) & digitMask;
    if (next === selected) return;
    assert.equal(next & (next - 1), 0, 'Only one digit may be on');
    if (selected) {
        assert.equal(next, 0, 'Blank a digit before selecting the next');
        scans.push({digit: 31 - Math.clz32(selected), segments: latched,
            start: startCycle, duration: cpu.cycles - startCycle});
    }
    selected = next;
    if (selected) startCycle = cpu.cycles;
});

while (scans.length < 9 && cpu.cycles < 1_600_000) {
    avrInstruction(cpu);
    cpu.tick();
}

assert.equal(scans.length, 9, 'Expected three complete scans of 1.23 in the first 100 ms');
assert.deepEqual(scans.map(({digit, segments}) => [digit, segments]), [
    [1, 0x86], [2, 0x5b], [3, 0x4f],
    [1, 0x86], [2, 0x5b], [3, 0x4f],
    [1, 0x86], [2, 0x5b], [3, 0x4f],
]);
for (const {duration} of scans) {
    assert.ok(duration >= 26_000 && duration <= 32_000,
        `A lit digit should stay on for about 1.75 ms, got ${(duration / 16_000).toFixed(3)} ms`);
}
for (let index = 3; index < scans.length; index++) {
    const period = scans[index].start - scans[index - 3].start;
    assert.ok(period >= 156_000 && period <= 170_000,
        `A digit should repeat about every 10 ms, got ${(period / 16_000).toFixed(3)} ms`);
}
const onTimes = scans.map(({duration}) => duration / 16_000);
console.log(`Decoded 1.23 across three scans. Digit on-times ${Math.min(...onTimes).toFixed(3)}–${Math.max(...onTimes).toFixed(3)} ms; no overlap.`);
