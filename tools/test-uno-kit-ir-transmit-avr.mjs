#!/usr/bin/env node
// SPDX-License-Identifier: MIT
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {createRequire} from 'node:module';
import {join, resolve} from 'node:path';
import {pathToFileURL} from 'node:url';

const [hexPath, manifest, mode = 'normal', boardPath] = process.argv.slice(2);
assert.ok(hexPath && manifest && ['normal', 'busy'].includes(mode),
    'Usage: node tools/test-uno-kit-ir-transmit-avr.mjs FIRMWARE.hex /path/to/avr8js/package.json [normal|busy] [BW_BOARD_DIR]');
const hex = readFileSync(hexPath, 'ascii');
const edges = [];
let output = '';
let ledMilliAmps;

if (boardPath) {
    const directory = resolve(boardPath);
    const {main} = JSON.parse(readFileSync(join(directory, 'package.json'), 'utf8'));
    const {BoardImpl, createDebugTarget, registerAllDevices} =
        await import(pathToFileURL(join(directory, main)).href);
    registerAllDevices();

    class ObservedBoard extends BoardImpl {
        setPin(pin, pinMode, high) {
            super.setPin(pin, pinMode, high);
            if (pin !== 'D3' || pinMode !== 'pushpull' || high === (edges.at(-1)?.high ?? false)) return;
            edges.push({cycle: Math.round(Number(this.getTime()) * 0.016), high});
            if (high && ledMilliAmps === undefined) {
                ledMilliAmps = Math.abs(this.branchCurrent('emitter', 'anode')) * 1000;
            }
        }
    }
    const board = new ObservedBoard(5);
    const net = (id, ...pairs) => ({id, terminals: pairs.map(([part, terminal]) => ({part, terminal}))});
    board.setNetlist([
        {id: 'uno', kind: 'mcu', terminals: ['D3'], params: {pins: ['D3']}},
        {id: 'limiter', kind: 'resistor', terminals: ['a', 'b'], params: {ohms: 1000}},
        {id: 'emitter', kind: 'led', terminals: ['anode', 'cathode'], params: {vForward: 1.2}},
        {id: 'gnd', kind: 'gnd', terminals: ['gnd'], params: {}},
    ], [
        net('carrier', ['uno', 'D3'], ['limiter', 'a']),
        net('anode', ['limiter', 'b'], ['emitter', 'anode']),
        net('ground', ['emitter', 'cathode'], ['gnd', 'gnd']),
    ]);
    board.setPower(true);
    const {adapter} = await createDebugTarget('avr8js', {board, chip: 'atmega328p', clockHz: 16_000_000, hex});
    if (mode === 'busy') adapter.cpu.data[0x70] = 1;
    adapter.onSerial(byte => { output += String.fromCharCode(byte); });
    for (let ms = 0; ms < 440 && !output.includes('\n'); ms += 5) adapter.advanceNs(5_000_000);
    if (mode === 'normal') assert.ok(ledMilliAmps > 3 && ledMilliAmps < 4, `LED current ${ledMilliAmps} mA`);
} else {
    const {CPU, avrInstruction, AVRIOPort, portDConfig, AVRTimer, timer0Config,
        timer1Config, timer2Config, AVRUSART, usart0Config} = createRequire(resolve(manifest))(resolve(manifest, '..'));

    const program = new Uint16Array(0x4000);
    const flash = new Uint8Array(program.buffer);
    let base = 0;
    for (const line of hex.trim().split(/\r?\n/)) {
        assert.match(line, /^:[\da-f]+$/i);
        const record = Buffer.from(line.slice(1), 'hex');
        const [size, addressHigh, addressLow, type] = record;
        assert.equal(record.length, size + 5);
        assert.equal(record.reduce((sum, byte) => sum + byte, 0) & 255, 0);
        if (type === 0) {
            const address = base + (addressHigh << 8) + addressLow;
            flash.set(record.subarray(4, 4 + size), address);
        } else if (type === 2 || type === 4) {
            base = record.readUInt16BE(4) * (type === 2 ? 16 : 65536);
        }
    }

    const cpu = new CPU(program);
    const portD = new AVRIOPort(cpu, portDConfig);
    new AVRTimer(cpu, timer0Config);
    new AVRTimer(cpu, timer1Config);
    new AVRTimer(cpu, timer2Config);
    const serial = new AVRUSART(cpu, usart0Config, 16_000_000);
    if (mode === 'busy') cpu.data[0x70] = 1;   // TIMSK2.TOIE2 reserves Timer 2
    portD.addListener((value, previous) => {
        if ((value ^ previous) & 8) edges.push({cycle: cpu.cycles, high: Boolean(value & 8)});
    });
    serial.onByteTransmit = byte => { output += String.fromCharCode(byte); };
    while (cpu.cycles < 7_000_000 && !output.includes('\n')) {
        avrInstruction(cpu);
        cpu.tick();
    }
}

if (mode === 'busy') {
    assert.equal(output.trim(), '-2');
    assert.deepEqual(edges, []);
    console.log('Timer 2 busy: sender returned -2 and D3 had no edges');
    process.exit(0);
}
assert.equal(output.trim(), '0', 'firmware must finish all three frames');
assert.equal(edges.at(-1)?.high, false, 'D3 must finish low');

const bursts = [];
for (const edge of edges) {
    if (edge.high && (!bursts.length || edge.cycle - bursts.at(-1).at(-1).cycle > 1600)) bursts.push([]);
    bursts.at(-1).push(edge);
}
const frames = [];
for (const burst of bursts) {
    const frame = frames.at(-1);
    if (!frame || burst[0].cycle - frame.at(-1).at(-1).cycle > 80_000) frames.push([]);
    frames.at(-1).push(burst);
}
assert.deepEqual(frames.map(frame => frame.length), [34, 2, 34]);

const durations = [];
let cyclesInPeriods = 0;
let periodCount = 0;
let highCycles = 0;
const expectedBytes = [[0x00, 0xff, 0x45, 0xba], null, [0x34, 0x12, 0xa5, 0x5a]];
for (const [frameIndex, frame] of frames.entries()) {
    const bytes = expectedBytes[frameIndex];
    for (const [index, burst] of frame.entries()) {
        const rising = burst.filter(edge => edge.high);
        for (let i = 1; i < rising.length; i++) {
            const period = rising[i].cycle - rising[i - 1].cycle;
            assert.ok(Math.abs(period - 424) <= 8, `carrier period ${period} CPU cycles`);
            cyclesInPeriods += period;
            periodCount++;
        }
        for (let i = 2; i + 2 < burst.length; i += 2) {
            const width = burst[i + 1].cycle - burst[i].cycle;
            assert.ok(width >= 110 && width <= 164, `carrier high pulse ${width} CPU cycles`);
            highCycles += width;
        }
        const mark = (burst.at(-1).cycle - burst[0].cycle) / 16;
        const expectedMark = index === 0 ? 9000 : 560;
        assert.ok(Math.abs(mark - expectedMark) < 70, `frame ${frameIndex} mark ${index}: ${mark} µs`);
        if (index + 1 === frame.length) continue;
        // Approximate the carrier's gating boundary at the next rising
        // edge after the last complete PWM cycle.
        const space = (frame[index + 1][0].cycle - rising.at(-1).cycle - 424) / 16;
        const bit = index - 1;
        const expectedSpace = index === 0 ? (bytes ? 4500 : 2250)
            : ((bytes[bit >> 3] >> (bit & 7)) & 1) ? 1690 : 560;
        assert.ok(Math.abs(space - expectedSpace) < 75, `frame ${frameIndex} space ${index}: ${space} µs`);
    }
    durations.push((frame.at(-1).at(-1).cycle - frame[0][0].cycle) / 16);
}
const repeatMs = (frames[1][0][0].cycle - frames[0][0][0].cycle) / 16_000;
assert.ok(repeatMs >= 105 && repeatMs <= 115, `repeat start interval ${repeatMs} ms`);
const interiorPeriods = bursts.reduce((sum, burst) => sum + burst.length / 2 - 2, 0);
console.log(JSON.stringify({carrierHz: Math.round(16_000_000 * periodCount / cyclesInPeriods),
    dutyPercent: Number((100 * highCycles / (424 * interiorPeriods)).toFixed(1)),
    repeatMs: Number(repeatMs.toFixed(2)), durationUs: durations.map(Math.round),
    standard: '00 45', extended: '1234 A5', ledMilliAmps}));
