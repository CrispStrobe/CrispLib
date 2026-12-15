// SPDX-License-Identifier: MIT
// Usage: node tests/replay-uno-kit-nrf24.mjs /path/to/avr8js firmware.hex send|receive
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {createRequire} from 'node:module';
import {resolve} from 'node:path';

const [, , modulePath, hexPath, role] = process.argv;
assert(modulePath && hexPath && ['send', 'receive'].includes(role),
    'provide avr8js path, Uno R3 HEX image and send|receive');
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
const address = [0xa1, 0xb2, 0xc3, 0xd4, 0xe5];
const registers = new Uint8Array(32);
const addresses = new Map();
const selectMask = 4, enableMask = 2;
let status = 0, selected = false, ceStarted = null;
let frame = [], payload = [], fifo = [], radioCount = 0, output = '';

function checkRadioConfig(receive) {
    assert.equal(registers[0], receive ? 0x0f : 0x0e, 'powered-up CRC16 and RX/TX mode');
    assert.equal(registers[1], 1, 'auto ACK enabled on pipe 0');
    assert.equal(registers[4], 0xf5, 'five retries spaced by 4 ms');
    assert.equal(registers[2], 1, 'pipe 0 enabled');
    assert.equal(registers[3], 3, 'five-byte address width');
    assert.equal(registers[5], 76, 'radio channel');
    assert.equal(registers[6], 6, '1 Mbps');
    assert.equal(registers[0x11], 1, 'fixed one-byte payload');
    assert.equal(registers[0x1c], 0);
    assert.equal(registers[0x1d], 0);
    assert.deepEqual(addresses.get(0x10), address);
    assert.deepEqual(addresses.get(0x0a), address);
}

function finishFrame() {
    const [command, ...data] = frame;
    if (command === undefined) return;
    if ((command & 0xe0) === 0x20) {
        const register = command & 31;
        if (register === 0x0a || register === 0x10) addresses.set(register, data);
        else if (register === 7) status &= ~data[0];
        else registers[register] = data[0];
    } else if (command === 0xe1) payload = [];
    else if (command === 0xe2) fifo = [];
    else if (command === 0xa0) payload = data;
    else if (command === 0x61) {
        assert.equal(data.length, fifo.length, 'receiver clocks out the configured payload');
        fifo = [];
        radioCount++;
    }
}

// Model the radio's SPI registers, CE transition, and one incoming packet.
portB.addListener((next, old) => {
    if ((next ^ old) & selectMask) {
        selected = !(next & selectMask);
        if (selected) frame = [];
        else finishFrame();
    }
    if ((next ^ old) & enableMask) {
        if (next & enableMask) {
            checkRadioConfig(role === 'receive');
            if (role === 'receive') {
                fifo = [14];
                status |= 0x40;
            } else {
                assert.deepEqual(payload, [14]);
                ceStarted = cpu.cycles;
                status |= 0x20;
            }
        } else if (ceStarted !== null) {
            assert(cpu.cycles - ceStarted >= 160, 'CE transmit pulse is at least 10 µs');
            ceStarted = null;
            radioCount++;
        }
    }
});
spi.onTransfer = value => {
    assert(selected && spi.isMaster && spi.spiMode === 0);
    assert.equal(cpu.data[portBConfig.DDR] & 0x3e, 0x2e, 'D12 is input; D9, D10, D11 and D13 are outputs');
    const index = frame.length;
    frame.push(value);
    if (!index) return status;
    const command = frame[0];
    if ((command & 0xe0) === 0) {
        if (command === 0x17) return fifo.length ? 0 : 1;
        return registers[command];
    }
    if (command === 0x61) return fifo[index - 1] ?? 0;
    return status;
};
serial.onByteTransmit = byte => { output += String.fromCharCode(byte); };
const expected = /(?:^|\n)(?:(?:Sent|Received)\s+)?14\r?\n/;
for (let i = 0; i < 2500000 && !expected.test(output); i++) {
    avrInstruction(cpu);
    cpu.tick();
}
assert.match(output, expected, `PC=${cpu.pc.toString(16)} cycles=${cpu.cycles} packets=${radioCount}`);
assert.equal(radioCount, 1);
assert.equal(status & 0x70, 0, 'firmware clears IRQ flags after the packet');
process.stdout.write(output.trimEnd() + '\n');
