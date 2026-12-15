// SPDX-License-Identifier: MIT
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {createRequire} from 'node:module';
import {resolve} from 'node:path';

const [modulePath, hexPath] = process.argv.slice(2);
assert(modulePath && hexPath, 'Provide the AVR8js module path and the KitLCDEntry HEX image');
const {CPU, avrInstruction, AVRIOPort, portBConfig, portDConfig, AVRTimer, timer0Config,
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
const control = new AVRIOPort(cpu, portBConfig);
const data = new AVRIOPort(cpu, portDConfig);
new AVRTimer(cpu, timer0Config);
const serial = new AVRUSART(cpu, usart0Config, 16_000_000);
const nibbles = [];
let dataPins = 0;
let output = '';
data.addListener(value => { dataPins = value; });
control.addListener((value, previous) => {
    if ((previous & 8) && !(value & 8)) {
        const bits = [5, 4, 3, 2].reduce((nibble, pin, index) =>
            nibble | (((dataPins >> pin) & 1) << index), 0);
        nibbles.push([Number(Boolean(value & 16)), bits]);
    }
});
serial.onByteTransmit = byte => { output += String.fromCharCode(byte); };
while (!output.endsWith('\n') && cpu.cycles < 12_000_000) {
    avrInstruction(cpu);
    cpu.tick();
}
assert.equal(output, 'LCD entry modes ready\r\n');
assert.deepEqual(nibbles.slice(0, 4), [[0, 3], [0, 3], [0, 3], [0, 2]]);
assert.equal(nibbles.length % 2, 0);

const frames = [];
for (let index = 4; index < nibbles.length; index += 2) {
    const [[rs, high], [nextRs, low]] = nibbles.slice(index, index + 2);
    assert.equal(rs, nextRs);
    frames.push([rs, (high << 4) | low]);
}
assert.deepEqual(frames, [
    [0, 0x28], [0, 8], [0, 1], [0, 6], [0, 12], // four-bit setup and increment mode
    [0, 4], [0, 0x82], [1, 67], [1, 66], [1, 65], // decrement and write CBA
    [0, 5], [0, 0xc3], [1, 33], // decrement and shift on the write
    [0, 7], [0, 0x50], ...[0, 4, 14, 31, 14, 4, 0, 0].map(row => [1, row]),
    [0, 5], [0, 1], [0, 5], // restore after CGRAM, then restore again after clear
    [0, 4], [0, 6], [0, 0x80], ...[82, 101, 97, 100, 121, 32, 2].map(byte => [1, byte]),
]);
console.log(`LCD1602 observed ${frames.length} command/data frames and a complete UART receipt.`);
