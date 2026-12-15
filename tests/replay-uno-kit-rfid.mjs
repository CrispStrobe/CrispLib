// SPDX-License-Identifier: MIT
// Usage: node tests/replay-uno-kit-rfid.mjs /path/to/avr8js firmware.hex pascal|basic
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {createRequire} from 'node:module';
import {resolve} from 'node:path';

const [, , modulePath, hexPath, language] = process.argv;
assert(modulePath && hexPath && ['basic', 'pascal'].includes(language),
    'provide avr8js path, Uno R3 HEX image and basic|pascal');
const require = createRequire(import.meta.url);
const {CPU, avrInstruction, AVRIOPort, portBConfig, portCConfig, portDConfig,
    AVRTimer, timer1Config, AVRSPI, spiConfig, AVRUSART, usart0Config} = require(resolve(modulePath));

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
new AVRIOPort(cpu, portCConfig);
new AVRIOPort(cpu, portDConfig);
new AVRTimer(cpu, timer1Config);
const spi = new AVRSPI(cpu, spiConfig, 16000000);
const serial = new AVRUSART(cpu, usart0Config, 16000000);
const cases = [
    [[0x26], [4, 0]],
    [[0x93, 0x20], [0x21, 0x32, 0x43, 0x54, 4]],
    [[0x93, 0x70, 0x21, 0x32, 0x43, 0x54, 4, 0x6c, 0xdc], [8, 0xb6, 0xdd]],
    [[0x50, 0, 0x57, 0xcd], []],
];
const registers = new Uint8Array(64);
registers[0x37] = 0x92;
let dataByte = false;
let reg = 0;
let reading = false;
let tx = [];
let fifo = [];
let exchange = 0;
let output = '';

// Model the RC522 at the SPI pins. The AVR instruction stream owns reset,
// chip select, SPI framing, field polling and UART output.
portB.addListener((next, old) => {
    if ((next ^ old) & 4) dataByte = false;
});
spi.onTransfer = value => {
    assert.equal(cpu.data[portBConfig.PORT] & 4, 0, 'D10 must select the reader');
    assert(spi.isMaster && spi.spiMode === 0);
    if (!dataByte) {
        dataByte = true;
        reg = (value & 0x7e) >> 1;
        reading = Boolean(value & 0x80);
        return 0;
    }
    if (reading) return reg === 9 ? fifo.shift() ?? 0 : registers[reg];
    registers[reg] = value;
    if (reg === 1 && value === 0x0f) registers[1] = 0;
    if (reg === 9) tx.push(value);
    if (reg === 10 && value === 0x80) tx = [];
    if (reg === 13 && (value & 0x80)) {
        const [request, answer] = cases[exchange] ?? [[0x26], []];
        assert.deepEqual(tx, request);
        if (exchange < cases.length) exchange++;
        assert.equal(value & 7, request[0] === 0x26 ? 7 : 0);
        fifo = answer.slice();
        registers[4] = fifo.length ? 0x20 : 1;
        registers[6] = 0;
        registers[10] = fifo.length;
        registers[12] = 0;
    }
    return 0;
};
serial.onByteTransmit = byte => { output += String.fromCharCode(byte); };
const expected = language === 'basic' ? /UID\s+33\s+50\s+67\s+84.*SAK\s+8\s/ : /33\s+50\s+67\s+84\s+8\s/;
for (let i = 0; i < 2000000 && !expected.test(output); i++) {
    avrInstruction(cpu);
    cpu.tick();
}
assert.match(output, expected, `PC=${cpu.pc.toString(16)} cycles=${cpu.cycles} exchange=${exchange}`);
assert.equal(exchange, cases.length);
process.stdout.write(output.trimEnd() + '\n');
