// SPDX-License-Identifier: MIT
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {createRequire} from 'node:module';
import {resolve} from 'node:path';

const [modulePath, hexPath] = process.argv.slice(2);
assert(modulePath && hexPath, 'Provide the AVR8js module path and the KitMatrixChain HEX image');
const {CPU, avrInstruction, AVRIOPort, portBConfig, AVRTimer, timer0Config,
    AVRUSART, usart0Config} = createRequire(import.meta.url)(resolve(modulePath));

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

const cpu = new CPU(program);
const port = new AVRIOPort(cpu, portBConfig);
new AVRTimer(cpu, timer0Config);
const serial = new AVRUSART(cpu, usart0Config, 16_000_000);
const frames = [];
let output = '';
let bits = 0;
let word = 0;
const clock = 32, load = 16, data = 8;
port.addListener((value, previous) => {
    const rising = value & ~previous;
    if ((rising & clock) && !(value & load)) {
        word = ((word << 1) | Number(Boolean(value & data))) >>> 0;
        ++bits;
    }
    if ((rising & load) && bits) {
        assert.equal(bits, 32, 'Both 16-bit words must fit under one LOAD pulse');
        frames.push([word >>> 16, word & 0xffff]);
        bits = word = 0;
    }
});
serial.onByteTransmit = byte => { output += String.fromCharCode(byte); };
while (!output.endsWith('\n') && cpu.cycles < 12_000_000) {
    avrInstruction(cpu);
    cpu.tick();
}
assert.equal(output, 'MAX7219 chain ready\r\n');

const init = [0x0c00, 0x0f00, 0x0900, 0x0b07, 0x0a04,
    0x0100, 0x0200, 0x0300, 0x0400, 0x0500, 0x0600, 0x0700, 0x0800, 0x0c01];
assert.deepEqual(frames, [
    ...init.map(value => [value, value]),
    [0, 0x0180], [0x0108, 0], [0x0148, 0], [0x0a02, 0],
    [0x0c00, 0], [0x0c01, 0],
]);
console.log(`MAX7219 observed ${frames.length} two-device frames with farthest-first data and NO-OP padding.`);
