// SPDX-License-Identifier: MIT
// Usage: node tests/replay-uno-kit-eeprom.mjs /path/to/avr8js firmware.hex
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {createRequire} from 'node:module';
import {resolve} from 'node:path';

const [, , modulePath, hexPath] = process.argv;
assert(modulePath && hexPath, 'provide avr8js path and an Uno R3 HEX image');
const require = createRequire(import.meta.url);
const {CPU, avrInstruction, AVRUSART, usart0Config, AVRTimer, timer1Config, AVREEPROM, eepromConfig,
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
    constructor(corrupt = false) {
        super(1024);
        this.corrupt = corrupt;
        this.operations = [];
    }

    eraseMemory(address) {
        this.operations.push(['erase', address]);
        super.eraseMemory(address);
    }

    writeMemory(address, value) {
        this.operations.push(['write', address, value]);
        if (!this.corrupt) super.writeMemory(address, value);
    }
}

function run(eeprom, busy = false, timer = true) {
    const cpu = new CPU(program);
    if (timer) new AVRTimer(cpu, timer1Config);
    new AVREEPROM(cpu, eeprom);
    if (busy) cpu.data[eepromConfig.EECR] = 2;
    const serial = new AVRUSART(cpu, usart0Config, 16000000);
    let output = '';
    let lines = 0;
    serial.onByteTransmit = byte => {
        output += String.fromCharCode(byte);
        if (byte === 10) lines++;
    };
    for (let i = 0; i < 2500000 && lines < 4; i++) {
        avrInstruction(cpu);
        cpu.tick();
    }
    assert.equal(lines, 4, `PC=${cpu.pc.toString(16)} cycles=${cpu.cycles}: ${output}`);
    const values = output.trim().split(/\r?\n/).map(line => Number(line.match(/-?\d+\s*$/)?.[0]));
    return {output, values};
}

const eeprom = new RecordingEeprom();
const first = run(eeprom);
assert.deepEqual(first.values, [255, 1, 0, 7]);
assert.deepEqual(eeprom.operations, [['erase', 1023], ['write', 1023, 7]]);
assert.equal(eeprom.readMemory(1023), 7);
const reboot = run(eeprom);
assert.deepEqual(reboot.values, [7, 0, 0, 7]);
assert.equal(eeprom.operations.length, 2, 'identical values do not erase or program EEPROM');
const timeout = run(eeprom, true);
assert.deepEqual(timeout.values, [-2, -2, -2, -2]);
const stoppedTimer = run(eeprom, true, false);
assert.deepEqual(stoppedTimer.values, [-2, -2, -2, -2]);
assert.equal(eeprom.operations.length, 2, 'a busy controller is left alone');
const corrupt = new RecordingEeprom(true);
assert.deepEqual(run(corrupt).values, [255, -3, -3, 255], 'verify failure is reported');
assert.equal(corrupt.operations.length, 4);
process.stdout.write(first.output);
