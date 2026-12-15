// SPDX-License-Identifier: MIT
// Usage: node tests/replay-uno-kit-eeprom.mjs /path/to/avr8js firmware.hex [byte|block|arduino-block]
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {createRequire} from 'node:module';
import {resolve} from 'node:path';

const [, , modulePath, hexPath, profile = 'byte'] = process.argv;
assert(modulePath && hexPath && ['byte', 'block', 'arduino-block'].includes(profile),
    'provide avr8js path, an Uno R3 HEX image and optionally a replay profile');
const require = createRequire(import.meta.url);
const {CPU, avrInstruction, AVRUSART, usart0Config, AVRTimer, timer0Config, timer1Config, AVREEPROM, eepromConfig,
    EEPROMMemoryBackend} = require(resolve(modulePath));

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

class RecordingEeprom extends EEPROMMemoryBackend {
    constructor({corruptAddress = -1, stallRead = false} = {}) {
        super(1024);
        this.corruptAddress = corruptAddress;
        this.stallRead = stallRead;
        this.operations = [];
        this.reads = [];
    }

    readMemory(address) {
        assert(address >= 0 && address < 1024, `out-of-range read at ${address}`);
        this.reads.push(address);
        // After the complete record is written, accept the first two bytes
        // of the block read and hold the controller busy for the third.
        if (this.stallRead && this.operations.length === 6 && address === 1021)
            this.cpu.data[eepromConfig.EECR] |= 2;
        return super.readMemory(address);
    }

    eraseMemory(address) {
        assert(address >= 0 && address < 1024, `out-of-range erase at ${address}`);
        this.operations.push(['erase', address]);
        super.eraseMemory(address);
    }

    writeMemory(address, value) {
        assert(address >= 0 && address < 1024, `out-of-range write at ${address}`);
        this.operations.push(['write', address, value]);
        if (address !== this.corruptAddress) super.writeMemory(address, value);
    }
}

function run(eeprom, {expectedLines = 4, busy = false, timer = true} = {}) {
    const cpu = new CPU(program);
    if (profile === 'arduino-block') new AVRTimer(cpu, timer0Config);
    if (timer) new AVRTimer(cpu, timer1Config);
    new AVREEPROM(cpu, eeprom);
    eeprom.cpu = cpu;
    if (busy) cpu.data[eepromConfig.EECR] = 2;
    const serial = new AVRUSART(cpu, usart0Config, 16000000);
    let output = '';
    let lines = 0;
    serial.onByteTransmit = byte => {
        output += String.fromCharCode(byte);
        if (byte === 10) lines++;
    };
    for (let i = 0; i < 2500000 && lines < expectedLines; i++) {
        avrInstruction(cpu);
        cpu.tick();
    }
    assert.equal(lines, expectedLines, `PC=${cpu.pc.toString(16)} cycles=${cpu.cycles}: ${output}`);
    const values = output.trim().split(/\r?\n/).map(line => Number(line.match(/-?\d+\s*$/)?.[0]));
    return {output, values};
}

function replayByte() {
    const eeprom = new RecordingEeprom();
    const first = run(eeprom);
    assert.deepEqual(first.values, [255, 1, 0, 7]);
    assert.deepEqual(eeprom.operations, [['erase', 1023], ['write', 1023, 7]]);
    assert.equal(eeprom.readMemory(1023), 7);
    const reboot = run(eeprom);
    assert.deepEqual(reboot.values, [7, 0, 0, 7]);
    assert.equal(eeprom.operations.length, 2, 'identical values do not erase or program EEPROM');
    const timeout = run(eeprom, {busy: true});
    assert.deepEqual(timeout.values, [-2, -2, -2, -2]);
    const stoppedTimer = run(eeprom, {busy: true, timer: false});
    assert.deepEqual(stoppedTimer.values, [-2, -2, -2, -2]);
    assert.equal(eeprom.operations.length, 2, 'a busy controller is left alone');
    const corrupt = new RecordingEeprom({corruptAddress: 1023});
    assert.deepEqual(run(corrupt).values, [255, -3, -3, 255], 'verify failure is reported');
    assert.equal(corrupt.operations.length, 4);
    return first.output;
}

function replayBlock() {
    const eeprom = new RecordingEeprom();
    const expectedLines = 12;
    const initial = [0, -1, -1];
    const record = [41, 255, 7, 126];
    const base = 1020;
    const addresses = record.map((_, index) => base + index);
    const writes = record.flatMap((byte, index) => byte === 255 ? [] :
        [['erase', addresses[index]], ['write', addresses[index], byte]]);
    const first = run(eeprom, {expectedLines});
    assert.deepEqual(first.values, [...initial, 3, 4, 0, 4, ...record, 0]);
    assert.deepEqual(eeprom.operations, writes, 'preflight and equal bytes do not program');
    const readForUpdate = addresses.flatMap((address, index) => record[index] === 255 ? [address] : [address, address]);
    assert.deepEqual(eeprom.reads, [...readForUpdate, ...addresses, ...addresses], 'preflight touched no EEPROM registers');
    assert.deepEqual(Array.from(eeprom.memory.subarray(base)), record);
    const reboot = run(eeprom, {expectedLines});
    assert.deepEqual(reboot.values, [...initial, 0, 4, 0, 4, ...record, 0]);
    assert.deepEqual(eeprom.operations, writes, 'reboot made no additional changes');
    const corrupt = new RecordingEeprom({corruptAddress: 1022});
    assert.deepEqual(run(corrupt, {expectedLines: 5}).values, [...initial, -3, 2]);
    assert.deepEqual(corrupt.operations, writes.slice(0, 4), 'update did not continue after a verification error');
    assert.deepEqual(Array.from(corrupt.memory.subarray(base)), [41, 255, 255, 255]);
    const stalled = new RecordingEeprom({stallRead: true});
    assert.deepEqual(run(stalled, {expectedLines: 11}).values, [...initial, 3, 4, -2, 2, 41, 255, -1, -1]);
    assert.deepEqual(stalled.operations, writes, 'a read timeout did not program anything');
    return first.output;
}

function replayArduinoBlock() {
    const eeprom = new RecordingEeprom();
    const record = [18, 42, 63];
    const writes = record.flatMap((byte, index) => [['erase', 32 + index], ['write', 32 + index, byte]]);
    const first = run(eeprom);
    assert.deepEqual(first.values, [3, ...record]);
    assert.deepEqual(eeprom.operations, writes);
    assert.deepEqual(Array.from(eeprom.memory.subarray(32, 35)), record);
    assert.deepEqual(run(eeprom).values, [0, ...record]);
    assert.deepEqual(eeprom.operations, writes, 'reboot made no additional changes');
    return first.output;
}

process.stdout.write(profile === 'byte' ? replayByte() : profile === 'block' ? replayBlock() : replayArduinoBlock());
