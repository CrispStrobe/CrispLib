#!/usr/bin/env node
// SPDX-License-Identifier: MIT
import assert from 'node:assert/strict';
import {spawn} from 'node:child_process';
import {once} from 'node:events';
import {readFile} from 'node:fs/promises';
import {join, resolve} from 'node:path';
import {createInterface} from 'node:readline';
import {fileURLToPath, pathToFileURL} from 'node:url';

const [packageDir, sendHex, receiveHex] = process.argv.slice(2);
assert.ok(packageDir && Boolean(sendHex) === Boolean(receiveHex),
    'Usage: node tools/test-nrf24-python-bw-board.mjs BW_BOARD_DIR [UNO_SEND.hex UNO_RECEIVE.hex]');
const packagePath = resolve(packageDir);
const {main} = JSON.parse(await readFile(join(packagePath, 'package.json'), 'utf8'));
const {BoardImpl, createDebugTarget, registerAllDevices} =
    await import(pathToFileURL(join(packagePath, main)).href);
registerAllDevices();

const signalPins = ['ce', 'csn', 'sck', 'mosi', 'miso'];
const radioTerminals = ['vcc', 'gnd', ...signalPins, 'irq'];
const part = (id, kind, terminals, params = {}) => ({id, kind, terminals, params});
const net = (id, ...pairs) => ({id, terminals: pairs.map(([part, terminal]) => ({part, terminal}))});

function radioBoard(pinSets, volts) {
    const board = new BoardImpl(volts);
    const supply = part('supply', 'vcc', ['vcc'], {volts: 3.3});
    const ground = part('ground', 'gnd', ['gnd']);
    const pins = pinSets.flat();
    const parts = [supply, ground, part('host', 'mcu', pins, {pins})];
    const power = [['supply', 'vcc']];
    const grounds = [['ground', 'gnd']];
    const nets = [];
    for (const [index, wiring] of pinSets.entries()) {
        const id = `radio${index}`;
        parts.push(part(id, 'nrf24l01', radioTerminals));
        power.push([id, 'vcc']);
        grounds.push([id, 'gnd']);
        wiring.forEach((pin, offset) => {
            nets.push(net(`${id}-${signalPins[offset]}`, ['host', pin], [id, signalPins[offset]]));
        });
    }
    board.setNetlist(parts, [net('power', ...power), net('ground', ...grounds), ...nets]);
    board.setPower(true);
    return board;
}

const pythonPins = [0, 1].map(index => signalPins.map((_, offset) => `P${index}.${offset}`));
const board = radioBoard(pythonPins, 3.3);
const advance = us => board.advanceTo(board.getTime() + BigInt(us) * 1000n);
const gpio = (index, signal) => pythonPins[index][signalPins.indexOf(signal)];
function pin(index, signal, value) {
    board.setPin(gpio(index, signal), 'pushpull', Boolean(value));
    advance(1);
}
function transfer(index, bytes) {
    // CSN is wired independently. Each driver request clocks only the data.
    assert.equal(board.readPin(gpio(index, 'csn')), 0);
    return bytes.map(byte => {
        let response = 0;
        for (let bit = 7; bit >= 0; bit--) {
            pin(index, 'mosi', (byte >> bit) & 1);
            pin(index, 'sck', true);
            response = ((response << 1) | board.readPin(gpio(index, 'miso'))) & 255;
            pin(index, 'sck', false);
        }
        return response;
    });
}

async function avr(path) {
    const wired = radioBoard([['D9', 'D10', 'D13', 'D11', 'D12']], 5);
    const {adapter} = await createDebugTarget('avr8js', {
        board: wired, chip: 'atmega328p', clockHz: 16_000_000, hex: await readFile(path, 'utf8'),
    });
    let serial = '';
    adapter.onSerial(byte => { serial += String.fromCharCode(byte); });
    return {
        advance: ms => adapter.advanceNs(ms * 1_000_000),
        reports: () => serial.split('\n').slice(0, -1).map(line => line.trim().replace(/\s+/g, ' ')),
        releaseCe: () => {
            wired.setPin('D9', 'pushpull', false);
            wired.advanceTo(wired.getTime() + 1000n);
        },
    };
}
const native = sendHex ? {sender: await avr(sendHex), receiver: await avr(receiveHex)} : null;
let done = false;
function perform([op, index, line, value]) {
    switch (op) {
    case 'advance': advance(index); return null;
    case 'pin': pin(index, line, value); return null;
    case 'level': return Boolean(board.readPin(gpio(index, line)));
    case 'retry-count': return board.getDeviceState(`radio${index}`)._retries;
    case 'spi': return transfer(index, line);
    case 'avr-arm-receiver':
        native.receiver.advance(130);
        assert.deepEqual(native.receiver.reports(), []);
        return null;
    case 'avr-disarm-receiver': native.receiver.releaseCe(); return null;
    case 'avr-reports': {
        const peer = native[index];
        for (let ms = 0; ms < 320 && peer.reports().length < line; ms += 2) peer.advance(2);
        const reports = peer.reports();
        assert.equal(reports.length, line, `${index} output: ${JSON.stringify(reports)}`);
        if (index === 'sender') assert.deepEqual(reports, ['1', '32']);
        return reports;
    }
    case 'done': done = true; return null;
    default: throw new Error(`unrecognized replay operation ${op}`);
    }
}

const fixture = fileURLToPath(new URL('../tests/replay-nrf24-python.py', import.meta.url));
const child = spawn(process.env.PYTHON || 'python3', ['-B', fixture, ...(native ? ['avr'] : [])],
    {stdio: ['pipe', 'pipe', 'inherit']});
const completion = once(child, 'close');
try {
    for await (const line of createInterface({input: child.stdout})) {
        let reply;
        try {
            reply = {result: perform(JSON.parse(line))};
        } catch (error) {
            reply = {error: error.message};
        }
        child.stdin.write(JSON.stringify(reply) + '\n');
    }
    const [exitCode] = await completion;
    assert.equal(exitCode, 0);
    assert.ok(done, 'Python did not complete the radio checks');
    console.log(`Python fixed, variable and queued packet links passed, including CircuitPython SPI${native ? ' in both directions with Uno firmware' : ''}`);
} finally {
    child.stdin.end();
    if (child.exitCode === null) child.kill();
}
