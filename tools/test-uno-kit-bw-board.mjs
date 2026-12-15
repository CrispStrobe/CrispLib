#!/usr/bin/env node
// SPDX-License-Identifier: MIT
import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import {join, resolve} from 'node:path';
import {pathToFileURL} from 'node:url';

const [packageDir, fixture, hexPath] = process.argv.slice(2);
const profiles = ['lcd', 'lcd-entry', 'max7219-chain', 'keypad-hold', 'encoder-capture',
    'ds1307', 'qmi8658c', 'qmi8658c-low', 'mfrc522', 'calibration'];
assert.ok(packageDir && hexPath && profiles.includes(fixture),
    `Usage: node tools/test-uno-kit-bw-board.mjs BW_BOARD_PACKAGE_DIR ${profiles.join('|')} FIRMWARE.hex`);

const directory = resolve(packageDir);
const metadata = JSON.parse(await readFile(join(directory, 'package.json'), 'utf8'));
const {BoardImpl, createDebugTarget, registerAllDevices} =
    await import(pathToFileURL(join(directory, metadata.main)).href);
registerAllDevices();

function part(id, kind, terminals, params = {}) {
    return {id, kind, terminals, params};
}

function connectBoard(pins, peripherals, wires, supply = 5) {
    const board = new BoardImpl(5);
    const parts = [part('uno', 'mcu', pins, {pins}),
        part('supply', 'vcc', ['vcc'], {volts: supply}), part('ground', 'gnd', ['gnd']), ...peripherals];
    const nets = wires.map((endpoints, index) => ({
        id: `wire${index}`,
        terminals: endpoints.map(endpoint => {
            const [device, terminal] = endpoint.split('.');
            return {part: device, terminal};
        }),
    }));
    board.setNetlist(parts, nets);
    board.setPower(true);
    return board;
}

function wirePins(pins, component, terminals) {
    return pins.map((pin, index) => [`uno.${pin}`, `${component}.${terminals[index]}`]);
}

function lcdBoard() {
    const pins = ['D12', 'D11', 'D5', 'D4', 'D3', 'D2'];
    const lcd = part('lcd', 'hd44780',
        ['vss', 'vdd', 'v0', 'rs', 'rw', 'e', 'd0', 'd1', 'd2', 'd3', 'd4', 'd5', 'd6', 'd7', 'a', 'k'],
        {rows: 2, cols: 16});
    return connectBoard(pins, [lcd], [
        ['supply.vcc', 'lcd.vdd', 'lcd.a'],
        ['ground.gnd', 'lcd.vss', 'lcd.v0', 'lcd.rw', 'lcd.k'],
        ...wirePins(pins, 'lcd', ['rs', 'e', 'd4', 'd5', 'd6', 'd7']),
    ]);
}

function matrixBoard() {
    const terminals = ['vcc', 'gnd', 'din', 'clk', 'cs', 'dout'];
    return connectBoard(['D10', 'D11', 'D13'],
        [part('near', 'max7219', terminals), part('far', 'max7219', terminals)], [
            ['supply.vcc', 'near.vcc', 'far.vcc'],
            ['ground.gnd', 'near.gnd', 'far.gnd'],
            ['uno.D10', 'near.cs', 'far.cs'],
            ['uno.D13', 'near.clk', 'far.clk'],
            ['uno.D11', 'near.din'],
            ['near.dout', 'far.din'],
        ]);
}

function i2cBoard(device, supply, powerPins = [], groundPins = []) {
    return connectBoard(['A4', 'A5'], [
        device,
        part('dataPullup', 'resistor', ['a', 'b'], {ohms: 4700}),
        part('clockPullup', 'resistor', ['a', 'b'], {ohms: 4700}),
    ], [
        ['supply.vcc', `${device.id}.vcc`, 'dataPullup.a', 'clockPullup.a', ...powerPins],
        ['ground.gnd', `${device.id}.gnd`, ...groundPins],
        ['uno.A4', `${device.id}.sda`, 'dataPullup.b'],
        ['uno.A5', `${device.id}.scl`, 'clockPullup.b'],
    ], supply);
}

function clockBoard() {
    const board = i2cBoard(part('rtc', 'ds1307', ['vcc', 'gnd', 'sda', 'scl', 'sqw']), 5);
    // Both example images read a previously commissioned, battery-backed RTC.
    Object.assign(board.getDeviceState('rtc'), {halted: false, hour: 12, min: 34, sec: 56});
    return board;
}

function imuBoard() {
    const imu = part('imu', 'qmi8658c', ['vcc', 'gnd', 'sda', 'scl', 'sa0'], {
        temperature: 24.5, ax: 4660 / 16384, ay: 1, az: -1, gx: 1, gy: -1, gz: -256,
    });
    return fixture === 'qmi8658c-low' ? i2cBoard(imu, 3.3, [], ['imu.sa0'])
        : i2cBoard(imu, 3.3, ['imu.sa0']);
}

function rfidBoard() {
    const pins = ['D9', 'D10', 'D11', 'D12', 'D13'];
    const reader = part('reader', 'mfrc522', ['vcc', 'gnd', 'cs', 'sck', 'mosi', 'miso', 'rst', 'irq'], {
        uid: '21324354', tagPresent: true,
    });
    return connectBoard(pins, [reader], [
        ['supply.vcc', 'reader.vcc'], ['ground.gnd', 'reader.gnd'],
        ...wirePins(pins, 'reader', ['rst', 'cs', 'mosi', 'miso', 'sck']),
    ], 3.3);
}

function calibrationBoard() {
    const board = connectBoard(['A0', 'A1'], [
        part('light', 'ldr', ['a', 'b'], {rDark: 15600}),
        part('divider', 'resistor', ['a', 'b'], {ohms: 10000}),
        part('probe', 'water_level_probe', ['vcc', 'gnd', 'out'], {wetness: 31.4}),
    ], [
        ['supply.vcc', 'light.a', 'probe.vcc'],
        ['ground.gnd', 'divider.b', 'probe.gnd'],
        ['uno.A0', 'light.b', 'divider.a'], ['uno.A1', 'probe.out'],
    ]);
    return board;
}

function inputBoard() {
    const pins = ['D10', 'D11', 'D12'];
    const peripherals = [part('rotary', 'ky040', ['vcc', 'gnd', 'clk', 'dt', 'sw'],
        {stepUs: 200, position: 0, pressed: false})];
    const wires = [
        ['supply.vcc', 'rotary.vcc'], ['ground.gnd', 'rotary.gnd'],
        ...wirePins(pins, 'rotary', ['clk', 'dt', 'sw']),
    ];
    if (fixture === 'keypad-hold') {
        const keypadPins = ['D2', 'D3', 'D4', 'D5', 'D6', 'D7', 'D8', 'D9'];
        const keypadTerminals = ['r0', 'r1', 'r2', 'r3', 'c0', 'c1', 'c2', 'c3'];
        pins.push(...keypadPins);
        peripherals.push(part('keypad', 'keypad_4x4', keypadTerminals, {pressed: -1}));
        wires.push(...wirePins(keypadPins, 'keypad', keypadTerminals));
    }
    return connectBoard(pins, peripherals, wires);
}

const board = fixture.startsWith('lcd') ? lcdBoard()
    : fixture === 'max7219-chain' ? matrixBoard()
        : fixture === 'ds1307' ? clockBoard()
            : fixture.startsWith('qmi8658c') ? imuBoard()
                : fixture === 'mfrc522' ? rfidBoard()
                    : fixture === 'calibration' ? calibrationBoard() : inputBoard();
const {adapter} = await createDebugTarget('avr8js', {
    board, chip: 'atmega328p', clockHz: 16_000_000, hex: await readFile(hexPath, 'utf8'),
});
let serial = '';
adapter.onSerial(byte => { serial += String.fromCharCode(byte); });
const advance = ms => adapter.advanceNs(ms * 1_000_000);
const lines = () => serial.trim().split(/\r?\n/).map(line => line.trim());

if (fixture.startsWith('lcd')) {
    advance(85);
    const lcd = board.getDeviceState('lcd');
    assert.ok(lcd.is4Bit && lcd.displayOn, 'the wired LCD must be on in four-bit mode');
    const expected = fixture === 'lcd-entry' ? ['ABCDE', '123 !'] : ['CrispLib on Uno', 'Pascal / BASIC'];
    assert.deepEqual(lcd.text.map(row => row.trimEnd()), expected);
    if (fixture === 'lcd-entry') assert.equal(lcd.displayShift, 0);
    console.log(JSON.stringify({fixture, text: expected}));
} else if (fixture === 'max7219-chain') {
    advance(65);
    const matrices = ['near', 'far'].map(id => {
        const {digits, intensity, shutdown} = board.getDeviceState(id);
        return {digits, intensity, shutdown};
    });
    console.log(JSON.stringify({fixture, matrices, serial: lines()}));
    assert.equal(lines().at(-1), '2', 'firmware must finish its two-panel demo');
    assert.deepEqual(matrices, [
        {digits: [0, 0, 0, 0, 0, 0, 0, 2], intensity: 4, shutdown: false},
        {digits: [65, 0, 0, 0, 0, 0, 0, 1], intensity: 2, shutdown: false},
    ]);
} else if (fixture === 'ds1307') {
    advance(1100);
    const timestamps = lines().map(line => line.replace(/\s/g, ''));
    assert.deepEqual(timestamps, ['12:34:56', '12:34:57'], serial);
    console.log(JSON.stringify({fixture, timestamps}));
} else if (fixture.startsWith('qmi8658c')) {
    for (let elapsed = 0; elapsed < 400 && serial.split('\n').length < 3; elapsed += 10) advance(10);
    const reports = serial.split('\n').slice(0, -1).map(line => line.trim());
    const imu = board.getDeviceState('imu');
    assert.ok(reports.length >= 2, `UART ${JSON.stringify(serial)}, address ${imu.address}, CTRL7 ${imu.regs[8]}, CTRL9 ${imu.regs[10]}, sample ${imu.sample}`);
    for (const report of reports) assert.match(report, /^(?:accel X raw low\/high:\s*)?52\s+(?:\/\s+)?18$/);
    assert.equal(imu.address, fixture === 'qmi8658c-low' ? 0x6b : 0x6a);
    assert.equal(imu.regs[8], 0x83);
    assert.equal(imu.clockGated, false);
    assert.deepEqual(Array.from(imu.sample), [6272, 4660, 16384, -16384, 128, -128, -32768]);
    console.log(JSON.stringify({fixture, reports}));
} else if (fixture === 'mfrc522') {
    const tag = /^(?:UID\s+)?33\s+50\s+67\s+84\s+(?:SAK\s+)?8$/;
    const reports = () => lines().filter(line => tag.test(line));
    advance(250);
    assert.equal(reports().length, 1, serial);
    advance(250);
    assert.equal(reports().length, 1, serial);
    board.setPartParam('reader', 'tagPresent', false);
    advance(250);
    board.setPartParam('reader', 'tagPresent', true);
    advance(250);
    assert.equal(reports().length, 2, serial);
    assert.ok(lines().every(line => line.includes('classroom tag') || tag.test(line)), serial);
    console.log(JSON.stringify({fixture, reports: reports()}));
} else if (fixture === 'calibration') {
    advance(100);
    assert.deepEqual(lines().map(line => line.replace(/\s+/g, ' ')), ['400 270', '350 25'], serial);
    board.setPartParam('probe', 'wetness', 51.2);
    advance(500);
    const reports = lines().map(line => line.replace(/\s+/g, ' '));
    assert.deepEqual(reports, ['400 270', '350 25', '400 440', '350 40'], serial);
    console.log(JSON.stringify({fixture, reports}));
} else if (fixture === 'keypad-hold') {
    advance(20);
    board.setPartParam('keypad', 'pressed', 5);
    advance(140);
    board.setPartParam('keypad', 'pressed', -1);
    advance(35);
    board.setPartParam('keypad', 'pressed', 5);
    advance(140);
    const keypadReports = lines().filter(line => /^[KH]\s/.test(line));
    assert.deepEqual(keypadReports, ['K 53', 'H 53', 'K 53', 'H 53']);
    console.log(JSON.stringify({fixture, keypadReports}));
} else {
    advance(25);
    // Sample the wired contacts at adapter boundaries below the model's
    // 200 us quarter-step. A single 30 ms slice can hide a whole detent.
    const advanceTurn = ms => {
        for (let slice = 0; slice < ms * 10; slice++) advance(0.1);
    };
    board.setPartParam('rotary', 'position', 2);
    advanceTurn(30);
    board.setPartParam('rotary', 'position', 1);
    advanceTurn(30);
    board.setPartParam('rotary', 'pressed', true);
    advance(35);
    board.setPartParam('rotary', 'pressed', false);
    advance(35);
    const reports = lines();
    assert.ok(reports.some(line => /^(R\s+0|Turn the encoder and press its switch)$/.test(line)), serial);
    const positions = reports.filter(line => /^(E|ENC)\s/.test(line)).map(line => Number(line.split(/\s+/).at(-1)));
    const button = reports.filter(line => /^(S|SW)\s/.test(line)).map(line => Number(line.split(/\s+/).at(-1)));
    assert.deepEqual(positions.slice(-2), [2, 1], serial);
    assert.deepEqual(button, [1, 0], serial);
    console.log(JSON.stringify({fixture, positions, button}));
}
