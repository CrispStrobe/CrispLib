#!/usr/bin/env node
// SPDX-License-Identifier: MIT
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {createRequire} from 'node:module';
import {resolve} from 'node:path';

const [hexPath, avr8jsManifest, fixture = 'kit'] = process.argv.slice(2);
assert.ok(hexPath && avr8jsManifest && ['kit', 'calibration'].includes(fixture),
    'Usage: node tools/test-uno-kit-analog-avr.mjs FIRMWARE.hex /path/to/avr8js/package.json [kit|calibration]');
const calibration = fixture === 'calibration';

const {CPU, avrInstruction, AVRADC, adcConfig, AVRIOPort, portDConfig, AVRUSART, usart0Config, AVRTimer, timer1Config} =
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
const adc = new AVRADC(cpu, adcConfig);
const portD = new AVRIOPort(cpu, portDConfig);
const uart = new AVRUSART(cpu, usart0Config, 16_000_000);
new AVRTimer(cpu, timer1Config);

const inputCodes = calibration ? [400, 270] : [512, 768, 512];
// Light is one quarter of the way from (300, 100) to (700, 1100).
// Water is 60/230 of the way from (210, 20) to (440, 40), rounded to whole mm.
const cookedValues = calibration ? [350, 25] : [0, 481, 250, 0];
for (const [channel, count] of inputCodes.entries()) {
    // Put the voltage inside the desired ADC bin. AVR8js floors 1024 * V / AVCC.
    adc.channelValues[channel] = (count + 0.25) * adc.avcc / 1024;
}
const channels = [];
const convert = adc.onADCRead;
adc.onADCRead = input => {
    if (channels.at(-1) !== input.channel) channels.push(input.channel);
    convert(input);
};
if (!calibration) portD.setPin(2, false); // Active-low joystick switch.

const lines = [];
let line = '';
uart.onByteTransmit = byte => {
    if (byte === 10) {
        const report = line.trim();
        assert.match(report, /^-?\d+(?:\s+-?\d+)*$/, `Unexpected UART output ${JSON.stringify(report)}`);
        lines.push(report.split(/\s+/).map(Number));
        line = '';
    } else {
        line += String.fromCharCode(byte);
    }
};
for (let instruction = 0; lines.length < 2 && instruction < 1_000_000; instruction++) {
    avrInstruction(cpu);
    cpu.tick();
}

assert.deepEqual(channels.slice(0, inputCodes.length), inputCodes.map((_, channel) => channel),
    'Expected the fixture ADC channels in order');
assert.deepEqual(lines, [inputCodes, cookedValues],
    calibration ? 'Expected raw ADC, calibrated lux and calibrated water level in mm' :
        'Expected raw ADC, normalized joystick X/Y, thermistor in tenths of a degree C, and switch level');
console.log(calibration ?
    'ADC A0/A1 read 400 and 270. The calibration tables returned 350 lx and 25 mm.' :
    'ADC A0/A1/A2 read 512, 768 and 512. Joystick was 0/481, thermistor 25.0 °C, and D2 low.');
