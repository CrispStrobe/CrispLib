// SPDX-License-Identifier: MIT
// Usage: node tests/replay-uno-kit-max7219-chain.mjs /path/to/avr8js firmware.hex
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {createRequire} from 'node:module';
import {resolve} from 'node:path';

const [modulePath, hexPath] = process.argv.slice(2);
assert(modulePath && hexPath, 'Provide avr8js path and native MAX7219 example HEX image');
const {CPU, avrInstruction, AVRIOPort, portBConfig, AVRSPI, spiConfig,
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

const devices = 2;
const load = 4;
const auxiliary = 2;
const preflight = [0, -1, -1, 0, devices, -1, devices, -1, -1, -1, -1, -1, -1];
const drawCalls = 10;
const expectedLines = preflight.length + drawCalls + 1;

function run({stallFrame = -1} = {}) {
    const cpu = new CPU(program);
    const port = new AVRIOPort(cpu, portBConfig);
    const spi = new AVRSPI(cpu, spiConfig, 16_000_000);
    const serial = new AVRUSART(cpu, usart0Config, 16_000_000);
    const registers = Array.from({length: devices}, () => new Uint8Array(16));
    const frames = [];
    let pending = [];
    let output = '';
    let lines = 0;

    cpu.writeData(portBConfig.PORT, auxiliary);
    cpu.writeData(portBConfig.DDR, auxiliary);
    port.addListener((value, previous) => {
        if (!(value & ~previous & load) || !pending.length) return;
        if (frames.length === stallFrame) {
            assert.equal(pending.length, 2, 'LOAD must return high after a partial transfer');
            frames.push(pending);
        } else {
            assert.equal(pending.length, 2 * devices, 'every chip must receive one word per LOAD pulse');
            const words = [];
            for (let i = 0; i < devices; ++i) {
                const register = pending[2 * i];
                const value = pending[2 * i + 1];
                words.push(register * 256 + value);
                if (register !== 0) registers[devices - 1 - i][register] = value;
            }
            frames.push(words);
        }
        pending = [];
    });
    spi.onByte = value => {
        assert.equal(cpu.data[portBConfig.PORT] & load, 0, 'D10 LOAD must remain low during SPI');
        assert.equal(cpu.data[portBConfig.DDR] & 0x2c, 0x2c, 'D10, D11 and D13 must be outputs');
        assert(spi.isMaster && spi.spiMode === 0 && spi.dataOrder === 'msbFirst');
        assert.equal(spi.spiFrequency, 4_000_000);
        if (frames.length === stallFrame && pending.length === 2) return;
        cpu.addClockEvent(() => {
            pending.push(value);
            spi.completeTransfer(0);
        }, spi.transferCycles);
    };
    serial.onByteTransmit = byte => {
        output += String.fromCharCode(byte);
        if (byte === 10) ++lines;
    };
    while (lines < expectedLines && cpu.cycles < 12_000_000) {
        avrInstruction(cpu);
        cpu.tick();
    }
    assert.equal(lines, expectedLines, `PC=${cpu.pc.toString(16)} cycles=${cpu.cycles}: ${output}`);
    assert.equal(cpu.data[portBConfig.PORT] & (auxiliary | load), auxiliary | load);
    assert.equal(cpu.data[portBConfig.DDR] & auxiliary, auxiliary, 'D9 must remain available');
    assert.equal(pending.length, 0, 'no partial frame may remain selected');
    return {frames, registers, results: output.trim().split(/\s+/).map(Number)};
}

const init = [0x0c00, 0x0f00, 0x0900, 0x0b07, 0x0a04,
    0x0100, 0x0200, 0x0300, 0x0400, 0x0500, 0x0600, 0x0700, 0x0800, 0x0c01];
const normal = run();
assert.deepEqual(normal.results, [...preflight, ...Array(drawCalls).fill(0), devices]);
assert.deepEqual(normal.frames, [
    ...init.map(value => [value, value]),
    [0, 0x0180], [0x0108, 0], [0x0148, 0], [0x0140, 0],
    [0x0141, 0], [0x0200, 0], [0x0300, 0], [0x0400, 0],
    [0x0500, 0], [0x0600, 0], [0x0700, 0], [0x0801, 0],
    [0x0a02, 0], [0x0c00, 0], [0x0c01, 0],
    ...Array.from({length: 8}, (_, y) => [0, (y + 1) * 256]), [0, 0x0802],
]);
assert.deepEqual(Array.from(normal.registers[0].slice(1, 9)), [0, 0, 0, 0, 0, 0, 0, 2]);
assert.deepEqual(Array.from(normal.registers[1].slice(1, 9)), [65, 0, 0, 0, 0, 0, 0, 1]);
assert.equal(normal.registers[0][10], 4);
assert.equal(normal.registers[1][10], 2);

const stallFrame = init.length + 1;
const stalled = run({stallFrame});
assert.deepEqual(stalled.results, [...preflight, 0, -2, ...Array(drawCalls - 2).fill(-1), 0]);
assert.deepEqual(stalled.frames, [...normal.frames.slice(0, stallFrame), [1, 8]]);
console.log(`MAX7219 observed ${normal.frames.length} farthest-first frames, NO-OP padding, and SPI timeout handling.`);
