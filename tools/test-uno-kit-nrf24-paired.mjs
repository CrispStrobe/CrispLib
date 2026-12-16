#!/usr/bin/env node
// SPDX-License-Identifier: MIT
import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import {join, resolve} from 'node:path';
import {pathToFileURL} from 'node:url';

const [packageDir, sendHex, receiveHex, mode = 'fixed'] = process.argv.slice(2);
assert.ok(packageDir && sendHex && receiveHex && ['fixed', 'dynamic', 'network', 'native-network', 'native-queue', 'native-duplex'].includes(mode),
    'Usage: node tools/test-uno-kit-nrf24-paired.mjs BW_BOARD_PACKAGE_DIR SEND.hex RECEIVE.hex [fixed|dynamic|network|native-network|native-queue|native-duplex]');

const directory = resolve(packageDir);
const {main} = JSON.parse(await readFile(join(directory, 'package.json'), 'utf8'));
const {BoardImpl, createDebugTarget, registerAllDevices} =
    await import(pathToFileURL(join(directory, main)).href);
registerAllDevices();

async function uno(hexPath) {
    const board = new BoardImpl(5);
    const pins = ['D9', 'D10', 'D13', 'D11', 'D12'];
    const spi = ['ce', 'csn', 'sck', 'mosi', 'miso'];
    const part = (id, kind, terminals, params = {}) => ({id, kind, terminals, params});
    const net = (id, ...pairs) => ({id, terminals: pairs.map(([part, terminal]) => ({part, terminal}))});
    board.setNetlist([
        part('uno', 'mcu', pins, {pins}),
        part('radio', 'nrf24l01', ['vcc', 'gnd', ...spi, 'irq']),
        part('supply', 'vcc', ['vcc'], {volts: 3.3}),
        part('ground', 'gnd', ['gnd']),
    ], [
        net('power', ['supply', 'vcc'], ['radio', 'vcc']),
        net('ground', ['ground', 'gnd'], ['radio', 'gnd']),
        ...spi.map((pin, index) => net(pin, ['uno', pins[index]], ['radio', pin])),
    ]);
    board.setPower(true);
    const {adapter} = await createDebugTarget('avr8js', {
        board, chip: 'atmega328p', clockHz: 16_000_000, hex: await readFile(hexPath, 'utf8'),
    });
    let serial = '';
    adapter.onSerial(byte => { serial += String.fromCharCode(byte); });
    return {
        advance: ms => adapter.advanceNs(ms * 1_000_000),
        output: () => serial.split('\n').slice(0, -1).map(line => line.trim()),
        state: () => board.getDeviceState('radio'),
    };
}

const sender = await uno(sendHex);
function runUntilReports(node, count, budgetMs) {
    for (let elapsed = 0; elapsed < budgetMs && node.output().length < count; elapsed += 2) {
        node.advance(2);
    }
    assert.equal(node.output().length, count, JSON.stringify(node.output()));
}

if (mode === 'network' || mode === 'native-network') {
    const nativeNetwork = mode === 'native-network';
    const receiver = await uno(receiveHex);
    receiver.advance(150);
    assert.deepEqual(receiver.output(), []);
    assert.equal(receiver.state().regs[5], 42);
    assert.equal(receiver.state().regs[3], 2);
    assert.equal(receiver.state().regs[6] & 0x28, 8);
    runUntilReports(sender, 3, 250);
    assert.deepEqual(sender.output().map(line => line.replace(/\s+/g, ' ')),
        nativeNetwork ? ['42 43 44', '15', '2'] : ['ACK 42 43 44', 'NO_ACK 15', 'FIFO 16 17']);
    if (nativeNetwork) {
        assert.equal(receiver.state().regs[2], 6);
        assert.equal(receiver.state().regs[0x1c], 6);
        assert.equal(receiver.state().regs[0x1d], 7);
        assert.deepEqual(receiver.state().rxFifo.map(packet => packet.pipe), [2, 2, 1]);
    }
    runUntilReports(receiver, 3, 200);
    assert.deepEqual(receiver.output().map(line => line.replace(/\s+/g, ' ')),
        ['2 14', '2 15', nativeNetwork ? '1 16 17' : '2 16 17']);
    console.log(JSON.stringify({mode, sender: sender.output(), receiver: receiver.output()}));
    process.exit(0);
}

if (mode === 'native-queue') {
    runUntilReports(sender, 2, 200);
    assert.deepEqual(sender.output(), ['-7', '-4']);
    assert.equal(sender.state()._retries, 5);
    assert.equal(sender.state()._ce, false);
    assert.deepEqual(sender.state().txFifo.map(packet => packet.bytes), [[14], [15], [16]]);
    const receiver = await uno(receiveHex);
    const listening = () => (receiver.state().regs[0] & 3) === 3 && receiver.state()._ce;
    for (let elapsed = 0; elapsed < 250 && !listening(); elapsed += 10) {
        receiver.advance(10);
    }
    assert.ok(listening(), 'receiver is listening before retry: ' + JSON.stringify(receiver.output()));
    runUntilReports(sender, 3, 250);
    assert.deepEqual(sender.output(), ['-7', '-4', '1']);
    assert.equal(sender.state().txFifo.length, 0);
    assert.equal(sender.state()._ce, false);
    assert.deepEqual(receiver.state().rxFifo.map(packet => packet.bytes), [[14], [15], [16]]);
    runUntilReports(receiver, 3, 150);
    assert.deepEqual(receiver.output().map(line => line.replace(/^Received\s+/, '')), ['14', '15', '16']);
    console.log(JSON.stringify({mode, sender: sender.output(), receiver: receiver.output()}));
    process.exit(0);
}

if (mode === 'native-duplex') {
    const receiver = await uno(receiveHex);
    receiver.advance(140);
    assert.deepEqual(receiver.output(), []);
    assert.equal(receiver.state().regs[0] & 3, 3);
    assert.equal(receiver.state().regs[2], 6);
    assert.equal(receiver.state().regs[5], 42);
    assert.equal(receiver.state().regs[3], 2);
    assert.equal(receiver.state().regs[0x1d], 7);
    assert.deepEqual(receiver.state().txFifo.map(packet => packet.bytes), [[42, 43, 44]]);

    // Advance the initiator through both TX destinations and into return RX.
    sender.advance(190);
    assert.deepEqual(sender.output(), ['42 43 44']);
    assert.equal(sender.state().regs[0] & 3, 3);
    assert.equal(sender.state()._ce, true);
    assert.deepEqual(receiver.state().rxFifo.map(({pipe, bytes}) => [pipe, bytes]), [
        [2, [14]], [2, [15]], [1, [16]],
    ]);

    runUntilReports(receiver, 4, 140);
    assert.deepEqual(receiver.output(), ['2 14', '2 15', '1 16', '1']);
    assert.equal(receiver.state().txFifo.length, 0);
    assert.equal(receiver.state()._ce, false);
    assert.deepEqual(sender.state().rxFifo.map(({pipe, bytes}) => [pipe, bytes]), [
        [2, [21]], [2, [22]],
    ]);
    runUntilReports(sender, 3, 140);
    assert.deepEqual(sender.output(), ['42 43 44', '2 21', '2 22']);
    console.log(JSON.stringify({mode, sender: sender.output(), receiver: receiver.output()}));
    process.exit(0);
}

runUntilReports(sender, 1, 200);
assert.match(sender.output()[0], /^(?:(?:Radio status\s+)?-4|Send failed)$/,
    'an absent receiver must end in MAX_RT');
const retrySetup = sender.state().regs[4];
assert.ok([0xf5, 0x23].includes(retrySetup), 'native and Arduino retry settings');
assert.equal(sender.state()._retries, retrySetup & 15);
assert.equal(sender.state()._lost, 1);
assert.equal(sender.state().txFifo.length, 0, 'driver flushes the failed payload');

const receiver = await uno(receiveHex);
receiver.advance(130);
assert.deepEqual(receiver.output(), []);
assert.equal(receiver.state().regs[1], 1, 'matching receiver is ready to ACK pipe 0');

if (mode === 'dynamic') {
    for (const {state} of [sender, receiver]) {
        assert.equal(state().regs[0x1c], 1);
        assert.equal(state().regs[0x1d], 4);
    }
    const packets = [[14], Array.from({length: 32}, (_, index) => 71 + index)];
    for (const [index, bytes] of packets.entries()) {
        runUntilReports(sender, index + 2, 200);
        assert.equal(sender.output().at(-1), String(bytes.length));
        assert.deepEqual(receiver.state().rxFifo.map(packet => packet.bytes), [bytes]);
        runUntilReports(receiver, index + 1, 100);
        assert.equal(receiver.output().at(-1).replace(/\s+/g, ' '),
            `${bytes.length} ${bytes[0]} ${bytes.at(-1)}`);
        assert.equal(receiver.state().rxFifo.length, 0);
    }
} else {
    runUntilReports(sender, 2, 200);
    runUntilReports(receiver, 1, 100);
    assert.match(sender.output().at(-1), /^(?:(?:Sent|Acknowledged)\s+)?14$/, 'the next send is acknowledged');
    assert.match(receiver.output()[0], /^(?:Received\s+)?14$/);
}
assert.equal(sender.state()._retries, 0);
assert.equal(sender.state()._lost, 1);
console.log(JSON.stringify({mode, sender: sender.output(), receiver: receiver.output()}));
