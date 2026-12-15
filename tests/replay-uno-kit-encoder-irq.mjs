// SPDX-License-Identifier: MIT
// Usage: node tests/replay-uno-kit-encoder-irq.mjs /path/to/avr8js firmware.hex [demo]
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {createRequire} from 'node:module';
import {resolve} from 'node:path';

const [modulePath, hexPath, profile = 'fixture'] = process.argv.slice(2);
assert(modulePath && hexPath && ['fixture', 'demo'].includes(profile),
    'Provide avr8js path, Uno encoder HEX and optional demo profile');
const {CPU, avrInstruction, AVRIOPort, portBConfig, portCConfig, portDConfig,
    AVRTimer, timer1Config, AVRUSART, usart0Config} = createRequire(import.meta.url)(resolve(modulePath));

const program = new Uint16Array(16384);
const flash = new Uint8Array(program.buffer);
let base = 0;
for (const line of readFileSync(hexPath, 'ascii').trim().split(/\r?\n/)) {
    assert.match(line, /^:[\da-f]+$/i);
    const record = Buffer.from(line.slice(1), 'hex');
    const size = record[0];
    assert.equal(record.length, size + 5);
    assert.equal(record.reduce((sum, byte) => sum + byte, 0) & 255, 0);
    if (record[3] === 0) flash.set(record.subarray(4, 4 + size), base + record.readUInt16BE(1));
    if (record[3] === 2) base = record.readUInt16BE(4) * 16;
    if (record[3] === 4) base = record.readUInt16BE(4) * 65536;
}

const frequency = 16_000_000;
const cpu = new CPU(program);
const pins = new AVRIOPort(cpu, portBConfig);
new AVRIOPort(cpu, portCConfig);
new AVRIOPort(cpu, portDConfig);
new AVRTimer(cpu, timer1Config);
const uart = new AVRUSART(cpu, usart0Config, frequency);
const forward = [2, 0, 1, 3];
const reverse = [1, 0, 2, 3];
const pcint0 = portBConfig.pinChange.pinChangeInterrupt;
const pcifr = portBConfig.pinChange.PCIFR;
const snapshotMarker = 32;
const delivered = new Map();
const windows = [];
const reports = [];
let window = 0;
let partial = '';
let pending = [];
let done = false;
let snapshotOpen = false;
let snapshotEdge = false;
let highByteLoad = -1;

// Model externally driven logic levels. AVR8js does not simulate contact
// impedance or electrical bounce. The timed switch waveforms supply that
// bounce explicitly. The edge spacing does not establish a hardware rate
// limit. A diagonal A/B change is two pin writes in one CPU
// instant, with a single pending pin-change flag for both writes.
function quadrature(level) {
    pins.setPin(2, Boolean(level & 1));
    pins.setPin(3, Boolean(level & 2));
}

quadrature(3);
pins.setPin(4, true);

function replayDemo() {
    const events = [];
    for (const [at, levels] of [[42, forward], [42.4, forward], [85, reverse]]) {
        levels.forEach((level, index) => {
            events.push([(at + index * 0.1) * 16000, () => quadrature(level)]);
        });
    }
    for (const [at, level] of [[100, false], [106, true], [120, false], [160, true]]) {
        events.push([at * 16000, () => pins.setPin(4, level)]);
    }
    let output = '';
    let applied = 0;
    let interrupts = 0;
    uart.onByteTransmit = byte => { output += String.fromCharCode(byte); };
    while (cpu.cycles < 210 * 16000) {
        if (applied < events.length && cpu.cycles >= events[applied][0]) events[applied++][1]();
        if (cpu.pc === pcint0) interrupts++;
        avrInstruction(cpu);
        cpu.tick();
    }
    const lines = output.trim().split(/\r?\n/).map(line => line.trim());
    assert.match(lines[0], /^(R\s+0|Turn the encoder and press its switch)$/);
    const positions = lines.filter(line => /^(E|ENC)\s/.test(line)).map(line => Number(line.split(/\s+/).at(-1)));
    const states = lines.filter(line => /^(S|SW)\s/.test(line)).map(line => Number(line.split(/\s+/).at(-1)));
    assert.deepEqual(positions.slice(-2), [2, 1], output);
    assert.deepEqual(states, [1, 0], output);
    assert.equal(interrupts, 12);
    console.log('Uno encoder demo captured 12 pin changes across forward and reverse turns.');
}

if (profile === 'demo') {
    replayDemo();
    process.exit(0);
}

pins.addListener((value, old) => {
    if (window === 19 && ((value ^ old) & snapshotMarker)) snapshotOpen = Boolean(value & snapshotMarker);
});

const phases = new Map([
    [1, [...forward, ...forward, ...forward, ...reverse]],
    [2, [...forward, ...reverse]],
    [3, [...reverse, ...reverse]],
    [4, [2, 0]],
    [5, [1, 3]],
    [6, [2, 0]],
    [7, [1, 3, 0, 1, 3]],
    [8, forward],
    [9, forward],
    [10, reverse],
    [11, forward],
    [12, forward],
    [13, [2]],
    [14, []],
    [15, [0, 1, 3, 2]],
    [16, [0]],
    [19, []],
]);

function queueInputs(phase) {
    assert.equal(pending.length, 0, 'previous foreground work window must finish its waveform');
    const at = index => cpu.cycles + (index + 1) * (frequency / 5000);
    if (phase === 17 || phase === 18) {
        const release = phase === 18;
        pending = [release, !release, release, !release, release].map((level, index) => ({
            cycle: at(index),
            apply: () => pins.setPin(4, level),
        }));
    } else {
        assert(phases.has(phase), `unknown fixture phase ${phase}`);
        pending = phases.get(phase).map((level, index) => ({
            cycle: at(index),
            apply: () => {
                if (phase === 13) assert.equal(cpu.interruptsEnabled, false);
                quadrature(level);
                if (phase === 13) assert(cpu.data[pcifr] & 1, 'a real pin change must be pending through Reset');
            },
        }));
    }
}

uart.onByteTransmit = byte => {
    if (byte !== 10) {
        partial += String.fromCharCode(byte);
        return;
    }
    const [tag, ...fields] = partial.trim().split(/\s+/);
    const values = fields.map(Number);
    if (tag === 'W') {
        [window] = values;
        windows.push(window);
        queueInputs(window);
    } else {
        reports.push([tag, ...values]);
        done = tag === 'E';
    }
    partial = '';
};

function loadsByteFromSram(pc) {
    return (program[pc] & 0xfe0f) === 0x9000 && program[pc + 1] >= 0x100;
}

while (!done && cpu.cycles < 12_000_000) {
    while (pending.length && pending[0].cycle <= cpu.cycles) pending.shift().apply();
    if (snapshotOpen && !snapshotEdge) {
        const pc = cpu.pc;
        if (pc === highByteLoad) {
            assert.equal(cpu.interruptsEnabled, false, 'Position must keep interrupts masked through the high byte');
            quadrature(1);
            snapshotEdge = true;
        } else if (loadsByteFromSram(pc) && loadsByteFromSram(pc + 2) && program[pc + 3] === program[pc + 1] + 1) {
            // Both toolchains read the 16-bit position with two LDS instructions.
            // ACK briefly masks interrupts separately when adjusting the stack.
            assert.equal(cpu.interruptsEnabled, false, 'Position must mask interrupts for the low byte');
            highByteLoad = pc + 2;
        }
    }
    if (cpu.pc === pcint0) delivered.set(window, (delivered.get(window) ?? 0) + 1);
    avrInstruction(cpu);
    cpu.tick();
}
assert(done, `fixture stopped at PC=${cpu.pc.toString(16)}, phase=${window}, reports=${JSON.stringify(reports)}`);
assert.deepEqual(windows, Array.from({length: 19}, (_, i) => i + 1));
assert(snapshotEdge, 'the rollover edge must arrive within the atomic snapshot');
assert.deepEqual(reports, [
    ['I', 0, -2, -1, -1],
    ['I', 1, -1, 1, 1],
    ['I', 2, -1, 1, 0],
    ['R', 1, 2, 1, 0],
    ['R', 2, 2, 0, 0],
    ['R', 3, 0, -1, 0],
    ['R', 4, 0, 0, 0],
    ['I', 3, 0, 255, 0],
    ['R', 5, 255, 0, 0],
    ['R', 6, 256, 1, 0],
    ['R', 7, 256, 0, 0],
    ['R', 8, 0, 0, 0],
    ['R', 9, 2, 1, 0],
    ['R', 10, -4, -1, 0],
    ['R', 11, 32767, 1, 0],
    ['R', 12, 32767, 0, 0],
    ['M', 13, 32767, 0, 100],
    ['I', 4, 0, 0, 0],
    ['R', 14, 100, 0, 0],
    ['R', 15, 100, 0, 0],
    ['R', 16, 100, 1, 0],
    ['R', 0, 101, 0, 0],
    ['B', 17, 0, 0, 1],
    ['B', 18, 1, 1, 0],
    ['A', 19, 255, 256, 1],
    ['E', 0, 256, 0, 0],
]);

for (const phase of [1, 2, 3, 4, 5, 6, 7, 9, 10, 11, 12]) {
    assert.equal(delivered.get(phase), phases.get(phase).length, `PCINT0 delivered every edge in phase ${phase}`);
}
for (const phase of [8, 15, 16, 17, 18]) {
    assert.equal(delivered.get(phase) ?? 0, 0, `Unexpected PCINT0 during polling or switch bounce in phase ${phase}`);
}
assert.equal(delivered.get(19), 1, 'the snapshot defers one pin-change interrupt');
console.log('Uno encoder verified interrupt capture during keypad work, detents, polling compatibility, reset and switch debounce.');
