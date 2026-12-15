#!/usr/bin/env node
// SPDX-License-Identifier: MIT
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {createRequire} from 'node:module';
import {resolve} from 'node:path';

const [hexPath, profile, avr8jsManifest] = process.argv.slice(2);
assert.ok(hexPath && ['lcd', 'lcd-entry', 'stepper', 'inputs', 'inputs-hold'].includes(profile) && avr8jsManifest,
    'Usage: node tools/test-uno-kit-gpio-avr.mjs FIRMWARE.hex lcd|lcd-entry|stepper|inputs|inputs-hold /path/to/avr8js/package.json');

const {CPU, avrInstruction, AVRIOPort, portBConfig, portDConfig, AVRTimer, timer1Config, AVRUSART, usart0Config} =
    createRequire(resolve(avr8jsManifest))(resolve(avr8jsManifest, '..'));
const cpu = new CPU(loadFlash(hexPath));
const portB = new AVRIOPort(cpu, portBConfig);
const portD = new AVRIOPort(cpu, portDConfig);
new AVRTimer(cpu, timer1Config);
const cyclesPerMicrosecond = 16;

function loadFlash(path) {
    const flash = new Uint16Array(0x4000);
    let baseAddress = 0;
    for (const line of readFileSync(path, 'utf8').trim().split(/\r?\n/)) {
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
    return flash;
}

function runUntil(done, microseconds, beforeInstruction) {
    const limit = cpu.cycles + microseconds * cyclesPerMicrosecond;
    while (cpu.cycles < limit && !done()) {
        if (beforeInstruction) beforeInstruction();
        avrInstruction(cpu);
        cpu.tick();
    }
}

function replayLcd(entryDemo) {
    const e = 1 << 3;  // Uno D11
    const rs = 1 << 4; // Uno D12
    const dataPins = 0x3c; // Uno D5, D4, D3, D2 carry LCD DB4..DB7.
    const startup = [3, 3, 3, 2];
    const minimumStartupDelays = [15_000, 4_100, 100, 100];
    const initCommands = [0x28, 8, 1, 6, 12];
    const rows = entryDemo ? ['ABCDE', '123 !'] : ['CrispLib on Uno', 'Pascal / BASIC'];
    const screen = new Uint8Array(0x80).fill(32);
    const commands = [];
    let risesAt = 0;
    let fallingAt = 0;
    let readyNibbles = 0;
    let prefix;
    let address = 0;
    let byteDelay = 0;
    let direction = 1;
    let autoscroll = false;
    let shift = 0;
    const writes = [];
    function render() {
        return [0, 0x40].map(offset => Array.from({length: 16}, (_, column) =>
            String.fromCharCode(screen[offset + (shift + column) % 40])).join('').trimEnd());
    }
    function stepAddress() {
        if (direction === 1 && (address === 0x27 || address === 0x67)) address = (address ^ 0x40) & 0x40;
        else if (direction === -1 && (address === 0 || address === 0x40)) address = (address ^ 0x40) | 0x27;
        else address += direction;
    }

    portB.addListener((value, previous) => {
        if (!((value ^ previous) & e)) return;
        if (value & e) {
            risesAt = cpu.cycles;
            assert.equal(cpu.data[portBConfig.DDR] & (e | rs), e | rs, 'LCD RS and E must be outputs');
            assert.equal(cpu.data[portDConfig.DDR] & dataPins, dataPins, 'LCD DB4..DB7 must be outputs');
            return;
        }
        assert.ok(cpu.cycles - risesAt >= 4, 'LCD E high pulse shorter than 230 ns');
        const elapsed = (cpu.cycles - fallingAt) / cyclesPerMicrosecond;
        fallingAt = cpu.cycles;
        const data = (cpu.data[portDConfig.PORT] & dataPins) >> 2;
        const nibble = ((data & 1) << 3) | ((data & 2) << 1) | ((data & 4) >> 1) | ((data & 8) >> 3);
        const isData = Boolean(value & rs);
        if (readyNibbles < startup.length) {
            assert.equal(isData, false, 'LCD startup requires command mode');
            assert.equal(nibble, startup[readyNibbles], 'Incorrect LCD 4-bit initialization sequence');
            assert.ok(elapsed >= minimumStartupDelays[readyNibbles], `LCD startup delay ${readyNibbles + 1} was ${elapsed} us`);
            readyNibbles++;
            return;
        }
        if (prefix === undefined) {
            assert.ok(elapsed >= byteDelay, `LCD instruction spacing ${elapsed} us, expected at least ${byteDelay} us`);
            prefix = {nibble, isData};
            return;
        }
        assert.equal(isData, prefix.isData, 'LCD RS changed between high and low nibbles');
        const byte = (prefix.nibble << 4) | nibble;
        prefix = undefined;
        byteDelay = !isData && byte > 0 && byte <= 3 ? 1_520 : 37;
        if (isData) {
            assert.ok(commands.length >= initCommands.length, 'LCD data before initialization');
            screen[address] = byte;
            if (autoscroll) shift = (shift + direction + 40) % 40;
            writes.push({byte, address, shift, visible: render()});
            stepAddress();
        } else {
            if (commands.length < initCommands.length) {
                assert.equal(byte, initCommands[commands.length], 'Incorrect LCD setup command');
            }
            commands.push(byte);
            if (byte > 0 && byte <= 3) {
                address = 0;
                shift = 0;
                if (byte === 1) {
                    screen.fill(32);
                    direction = 1;
                }
            } else if (byte >= 4 && byte <= 7) {
                direction = byte & 2 ? 1 : -1;
                autoscroll = Boolean(byte & 1);
            } else if (byte & 0x80) {
                address = byte & 0x7f;
            }
        }
    });

    if (entryDemo) {
        runUntil(() => commands.at(-1) === 2, 250_000);
        assert.deepEqual(commands, [...initCommands, 4, 0xc2, 5, 0xc4, 7, 0x82, 6, 2]);
        assert.equal(String.fromCharCode(...writes.map(write => write.byte)), 'AB321!CDE');
        assert.deepEqual(writes.map(write => write.address), [0, 1, 0x42, 0x41, 0x40, 0x44, 2, 3, 4]);
        assert.deepEqual(writes.map(write => write.shift), [0, 0, 0, 0, 0, 39, 0, 1, 1]);
        assert.deepEqual(writes[5].visible, [' AB', ' 123 !'], 'Rightward shift affects both rows');
        assert.deepEqual(writes[7].visible, ['BCD', '23 !'], 'Leftward shift affects both rows');
        assert.deepEqual(writes[8].visible, ['BCDE', '23 !'], 'Autoscroll off holds the current shift');
        assert.deepEqual(render(), rows, 'Home restores both display origins and preserves DDRAM');
        assert.equal(address, 0, 'Home resets cursor address');
        console.log('HD44780 entry commands, DDRAM addresses, both shift directions, autoscroll off and Home passed.');
    } else {
        const expectedCharacters = rows.reduce((count, row) => count + row.length, 0);
        runUntil(() => writes.length === expectedCharacters, 250_000);
        const rendered = render();
        assert.deepEqual(rendered, rows, 'Incorrect text or DDRAM row addresses');
        assert.ok(commands.includes(0xc0), 'Expected second-row DDRAM address command');
        console.log(`HD44780 4-bit startup, clear timing and text passed: ${rendered.map(row => JSON.stringify(row)).join(' / ')}.`);
    }
}

function replayStepper() {
    const coilPins = 0xf0; // Uno D4..D7 connect to ULN2003 IN1..IN4.
    const expected = [1, 3, 2, 6, 4, 12, 8, 9, 8, 12, 4, 6, 2, 3, 1, 9, 0];
    const phases = [];
    portD.addListener((value, previous) => {
        const mask = (value & coilPins) >>> 4;
        if (mask === ((previous & coilPins) >>> 4)) return;
        assert.equal(cpu.data[portDConfig.DDR] & coilPins, coilPins, 'Stepper coil pins must be outputs');
        phases.push({mask, cycle: cpu.cycles});
    });
    runUntil(() => phases.length >= expected.length, 200_000);
    runUntil(() => false, 12_000);
    assert.deepEqual(phases.map(({mask}) => mask), expected, 'Expected eight forward and eight reverse phases, then coil release');
    for (let i = 1; i < phases.length - 1; i++) {
        const interval = (phases[i].cycle - phases[i - 1].cycle) / cyclesPerMicrosecond;
        assert.ok(interval >= 3_900 && interval <= 4_600, `Expected a 4 ms phase slot, got ${interval} us`);
    }
    const releaseDelay = (phases.at(-1).cycle - phases.at(-2).cycle) / cyclesPerMicrosecond;
    assert.ok(releaseDelay >= 3_900, 'Stepper must hold the last phase for a full slot before release');
    console.log(`ULN2003 received eight forward steps and eight reverse steps at 250 half-steps/s. All four outputs released after ${releaseDelay} us on the last phase.`);
}

function replayInputs(holds) {
    const uart = new AVRUSART(cpu, usart0Config, 16_000_000);
    const rows = 0x3c; // Uno D2..D5 are rows 0..3, driven low one at a time.
    const columns = [[portD, 6], [portD, 7], [portB, 0], [portB, 1]];
    const encoderA = 2; // Uno D10
    const encoderB = 3; // Uno D11
    const encoderSwitch = 4; // Uno D12
    let line = '';
    const reports = [];
    let keys = [];
    let nextEvent = 0;
    const scans = new Set();
    const ghostScans = new Set();
    uart.onByteTransmit = byte => {
        if (byte === 10) {
            reports.push({line: line.trim().replace(/\s+/g, ' '), cycle: cpu.cycles});
            line = '';
        } else {
            line += String.fromCharCode(byte);
        }
    };

    function updateColumns() {
        const rowOutputs = cpu.data[portDConfig.DDR] & rows;
        const lowRows = (rowOutputs & ~cpu.data[portDConfig.PORT]) >>> 2;
        assert.equal(rowOutputs & (rowOutputs - 1), 0, 'Drive only one keypad row at a time');
        if (lowRows) {
            scans.add(lowRows);
            if (keys.length > 1) ghostScans.add(lowRows);
        }

        // The undioded switch matrix can conduct through several closed
        // contacts. Propagate ground from the driven row to each connected
        // row and column. Three corners can thus appear as a rectangle.
        let grounded = lowRows;
        for (let previous = -1; previous !== grounded;) {
            previous = grounded;
            for (const [row, column] of keys) {
                const connected = (1 << row) | (1 << (4 + column));
                if (grounded & connected) grounded |= connected;
            }
        }
        for (let i = 0; i < columns.length; i++) {
            const [port, pin] = columns[i];
            port.setPin(pin, !(grounded & (1 << (4 + i))));
        }
    }

    function encoder(value) {
        portB.setPin(encoderA, Boolean(value & 1));
        portB.setPin(encoderB, Boolean(value & 2));
    }

    function setKeys(pressed) {
        keys = pressed;
        updateColumns();
    }

    portD.addListener(updateColumns);
    updateColumns();
    encoder(3);
    portB.setPin(encoderSwitch, true);

    const tap = [
        [25, () => setKeys([[1, 1]])], [27, () => setKeys([])],
        [30, () => setKeys([[1, 1]])], [90, () => setKeys([])],
    ];
    function encoderEvents(offset) {
        return [
            [offset, () => encoder(1)], [offset + 3, () => encoder(0)],
            [offset + 6, () => encoder(2)], [offset + 9, () => encoder(3)],
            [offset + 20, () => encoder(2)], [offset + 23, () => encoder(0)],
            [offset + 26, () => encoder(1)], [offset + 29, () => encoder(3)],
            [offset + 50, () => portB.setPin(encoderSwitch, false)],
            [offset + 90, () => portB.setPin(encoderSwitch, true)],
        ];
    }

    const events = holds ? [
        ...tap.slice(0, -1),                           // Key 5 bounces, then settles.
        [73, () => setKeys([[1, 1], [1, 2]])],          // Key 6 starts later.
        [122, () => setKeys([[1, 2]])],                 // A bounced release must not alter key 5.
        [124, () => setKeys([[1, 1], [1, 2]])],
        [245, () => setKeys([])],
        ...encoderEvents(280),
        [430, () => setKeys([[0, 0]])],                 // Key 1 is down before ambiguity begins.
        [490, () => setKeys([[0, 0], [0, 1], [1, 1]])],
        [580, () => setKeys([[0, 0]])],                 // Its hold interval must restart.
        [725, () => setKeys([])],
        [770, () => setKeys([[0, 0]])],                 // A full release rearms the key.
        [925, () => setKeys([])],
        [970, () => setKeys([[0, 0], [0, 1], [1, 1]])], // A long ghost by itself yields no events.
        [1090, () => setKeys([])],
    ] : [
        ...tap, ...encoderEvents(105),
        [220, () => setKeys([[0, 0], [0, 1], [1, 1]])], [270, () => setKeys([])],
    ];
    const cyclesPerMillisecond = cyclesPerMicrosecond * 1000;
    runUntil(() => false, holds ? 1_140_000 : 310_000, () => {
        if (nextEvent < events.length && cpu.cycles >= events[nextEvent][0] * cyclesPerMillisecond) {
            events[nextEvent++][1]();
        }
    });
    assert.deepEqual([...scans].sort(), [1, 2, 4, 8], 'The keypad must scan all four rows');
    assert.ok(ghostScans.has(1) && ghostScans.has(2), 'Firmware must scan the two rows of the ghost rectangle');
    const names = {K: 'KEY', H: 'HOLD', E: 'ENC', S: 'SW'};
    const observed = reports.map(({line}) => {
        const match = /^([A-Z]+) (-?\d+)$/.exec(line);
        assert.ok(match, `Unexpected UART output ${JSON.stringify(line)}`);
        const [, label, value] = match;
        return [names[label] ?? label, value];
    });
    const expected = holds ? [
        ['KEY', '53'], ['KEY', '54'], ['HOLD', '53'], ['HOLD', '54'],
        ['ENC', '-1'], ['ENC', '0'], ['SW', '1'], ['SW', '0'],
        ['KEY', '49'], ['HOLD', '49'], ['KEY', '49'], ['HOLD', '49'],
    ] : [
        ['KEY', '53'], ['ENC', '-1'], ['ENC', '0'], ['SW', '1'], ['SW', '0'],
    ];
    assert.deepEqual(observed, expected, 'Expected one-shot keypad events and encoder movement/switch reports');
    function checkTime(index, earliest, latest) {
        const time = reports[index].cycle / cyclesPerMillisecond;
        assert.ok(time >= earliest && time < latest, `Unexpected time ${time} ms for ${reports[index].line}`);
    }
    checkTime(0, 50, 90);
    if (holds) {
        checkTime(1, 93, 115);
        checkTime(2, 144, 170);
        checkTime(3, 173, 195);
        checkTime(8, 450, 480);
        checkTime(9, 658, 685);
        checkTime(10, 790, 820);
        checkTime(11, 870, 900);
        console.log('Keypad holds survived Timer 1 wrap and release bounce. Independent keys held once, ghost timing restarted, and release rearmed the key. Encoder reports passed.');
    } else {
        console.log('Keypad reported one debounced 5 and ignored the ghost rectangle. Encoder reported -1 then 0, and D12 reported press and release.');
    }
}

if (profile === 'lcd' || profile === 'lcd-entry') replayLcd(profile === 'lcd-entry');
else if (profile === 'stepper') replayStepper();
else replayInputs(profile === 'inputs-hold');
