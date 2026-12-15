// SPDX-License-Identifier: MIT
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {createRequire} from 'node:module';
import {resolve} from 'node:path';

const [hexPath, avr8jsManifest] = process.argv.slice(2);
assert.ok(hexPath && avr8jsManifest,
    'Usage: node tests/replay-arduino-uno-encoder.mjs FIRMWARE.hex /path/to/avr8js/package.json');
const require = createRequire(resolve(avr8jsManifest));
const {CPU, avrInstruction, AVRIOPort, portDConfig, AVRTimer, timer0Config,
    AVRUSART, usart0Config} = require(resolve(avr8jsManifest, '..'));

const program = new Uint16Array(16384);
const flash = new Uint8Array(program.buffer);
let base = 0;
for (const line of readFileSync(hexPath, 'utf8').trim().split(/\r?\n/)) {
    assert.match(line, /^:[\da-f]+$/i);
    const record = Buffer.from(line.slice(1), 'hex');
    const length = record[0];
    assert.equal(record.length, length + 5);
    assert.equal(record.reduce((sum, byte) => sum + byte, 0) & 255, 0);
    if (record[3] === 0) flash.set(record.subarray(4, length + 4), base + record.readUInt16BE(1));
    if (record[3] === 2) base = record.readUInt16BE(4) * 16;
    if (record[3] === 4) base = record.readUInt16BE(4) * 65536;
}

const cpu = new CPU(program);
const port = new AVRIOPort(cpu, portDConfig);
new AVRTimer(cpu, timer0Config);
const uart = new AVRUSART(cpu, usart0Config, 16_000_000);
let consoleText = '';
uart.onByteTransmit = byte => { consoleText += String.fromCharCode(byte); };
for (const pin of [2, 3, 4]) port.setPin(pin, true);

const events = [];
function detent(at, forward) {
    const [first, second] = forward ? [2, 3] : [3, 2];
    events.push([at, first, false], [at + 0.1, second, false],
        [at + 0.2, first, true], [at + 0.3, second, true]);
}
detent(42, true);
detent(42.4, true);
detent(85, false);
events.push([100, 4, false], [106, 4, true], [120, 4, false], [160, 4, true]);

let index = 0;
while (cpu.cycles < 210 * 16000) {
    if (index < events.length && cpu.cycles >= events[index][0] * 16000) {
        const [, pin, level] = events[index++];
        port.setPin(pin, level);
    }
    avrInstruction(cpu);
    cpu.tick();
}

const lines = consoleText.trim().split(/\r?\n/);
assert.equal(lines[0], 'Encoder ready', consoleText);
assert.deepEqual(lines.slice(-2), ['Pressed', 'Released'], consoleText);
const positions = lines.slice(1, -2);
assert.ok(positions.length >= 2 && positions.every(line => /^Position [12]$/.test(line)), consoleText);
assert.equal(positions.at(-2), 'Position 2', consoleText);
assert.equal(positions.at(-1), 'Position 1', consoleText);
console.log('Uno INT0/INT1 counted quick forward and reverse turns during foreground delays.');
