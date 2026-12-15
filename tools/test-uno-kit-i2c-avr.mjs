#!/usr/bin/env node
// SPDX-License-Identifier: MIT
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {createRequire} from 'node:module';
import {resolve} from 'node:path';
import {pathToFileURL} from 'node:url';

// Register fixtures exercise the native firmware and GPIO transactions.
// They do not model oscillator timekeeping or physical motion.
const [hexPath, profile, avr8jsManifest, i2cSlavePath] = process.argv.slice(2);
assert.ok(hexPath && ['clock', 'imu', 'imu-low'].includes(profile) && avr8jsManifest && i2cSlavePath,
    'Usage: node tools/test-uno-kit-i2c-avr.mjs FIRMWARE.hex clock|imu|imu-low AVR8JS/package.json BW_BOARD/src/devices/i2c-slave.js');

const {createI2CSlave, feedI2CSlave} = await import(pathToFileURL(resolve(i2cSlavePath)));
const {CPU, avrInstruction, AVRIOPort, portCConfig, AVRUSART, usart0Config, AVRTimer, timer1Config} =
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
const portC = new AVRIOPort(cpu, portCConfig);
new AVRTimer(cpu, timer1Config);
const uart = new AVRUSART(cpu, usart0Config, 16_000_000);
const clock = profile === 'clock';
const imuLow = profile === 'imu-low';
const deviceAddress = clock ? 0x68 : imuLow ? 0x6b : 0x6a;
const registers = new Uint8Array(256);
if (clock) registers.set([0x56, 0x34, 0x12, 4, 0x15, 0x12, 0x26]);
else registers[0] = 5;
let selectRegister = false;
let registerAddress = 0;
let output = '';
const addressed = [];
const writes = [];
const reads = [];
const statuses = [];
const i2c = createI2CSlave({
    onAddress(address, read) {
        addressed.push(address);
        selectRegister = !read;
        return address === deviceAddress;
    },
    onWriteByte(value) {
        if (selectRegister) {
            registerAddress = value;
            selectRegister = false;
            return;
        }
        writes.push([registerAddress, value]);
        registers[registerAddress] = value;
        if (!clock && registerAddress === 0x60 && value === 0xb0) {
            registers.fill(0);
            registers[0] = 5;
            registers[0x4d] = 0x80;
        }
        if (!clock && registerAddress === 0x0a) registers[0x2d] = value === 0x12 ? 0x80 : 0;
        if (!clock && registerAddress === 8 && value === 0x83) {
            registers.set([0x80, 0x18, 0x34, 0x12, 0, 0x40, 0, 0xc0, 0x80, 0, 0x80, 0xff, 0, 0x80], 0x33);
            registers[0x2d] = 1;
        }
        registerAddress = (registerAddress + 1) & 255;
    },
    onReadByte() {
        reads.push(registerAddress);
        const value = registers[registerAddress];
        if (!clock && registerAddress === 0x2d) {
            statuses.push(value);
            if (value & 1) registers[0x2d] |= 2;
        }
        if (!clock && registerAddress === 0x40) registers[0x2d] &= ~3;
        registerAddress = (registerAddress + 1) & 255;
        return value;
    },
});

uart.onByteTransmit = byte => { output += String.fromCharCode(byte); };
const sda = 4;
const scl = 5;
const sdaMask = 1 << sda;
const sclMask = 1 << scl;
portC.setPin(sda, true);
portC.setPin(scl, true);
let lastMaster = -1;
let drivenLow = false;
while (cpu.cycles < 7_000_000 && !output.includes('\n')) {
    avrInstruction(cpu);
    cpu.tick();
    const masterLow = cpu.data[portCConfig.DDR] & ~cpu.data[portCConfig.PORT] & (sclMask | sdaMask);
    if (masterLow === lastMaster) continue;
    lastMaster = masterLow;
    const clockHigh = !(masterLow & sclMask);
    const masterReleasesData = !(masterLow & sdaMask);
    const nextDrive = feedI2CSlave(i2c, clockHigh, masterReleasesData && !drivenLow);
    if (nextDrive === drivenLow) continue;
    drivenLow = nextDrive;
    portC.setPin(sda, !drivenLow);
    // Settle slave-driven SDA before the next master edge.
    feedI2CSlave(i2c, clockHigh, masterReleasesData && !drivenLow);
}

const line = output.trim().replace(/\s+/g, ' ');
if (clock) {
    assert.match(line, /^12\s*:\s*34\s*:\s*56$/);
    assert.deepEqual(reads, [0, 0, 1, 2, 3, 4, 5, 6]);
    assert.deepEqual(writes, []);
    console.log(`DS1307: read seconds plus a seven-byte clock snapshot and printed ${line}.`);
} else {
    assert.match(line, /^(?:accel X raw low\/high: )?52 (?:\/ )?18$/);
    assert.deepEqual(writes, [
        [0x60, 0xb0], [2, 0x40], [3, 6], [4, 0x46], [6, 0x55],
        [9, 0x80], [0x0b, 1], [0x0a, 0x12], [0x0a, 0], [8, 0x83],
    ]);
    assert.deepEqual(reads.slice(-14), Array.from({length: 14}, (_, index) => 0x33 + index));
    assert.deepEqual(statuses, [0x80, 0, 1, 3], 'Firmware must wait for command completion and data lock');
    if (imuLow) assert.deepEqual(addressed.slice(0, 2), [0x6a, 0x6b], 'Firmware must retry the alternate address');
    console.log(`QMI8658C at 0x${deviceAddress.toString(16)}: configured SyncSample, read the locked sample and printed ${line}.`);
}
