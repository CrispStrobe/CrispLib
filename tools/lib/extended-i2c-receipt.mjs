// SPDX-License-Identifier: MIT
import assert from 'node:assert/strict';

function writeFrame(frames, address, data) {
    const index = frames.findIndex(frame => frame.values[0] === address * 2 &&
        frame.values.slice(1).join(',') === data.join(','));
    assert.notEqual(index, -1, 'Missing write to 0x' + address.toString(16) + ' of ' + data);
    return index;
}

function readRegister(frames, address, register) {
    const read = frames[writeFrame(frames, address, [register]) + 1];
    assert.equal(read.values[0], address * 2 + 1);
    assert.equal(read.repeated, true);
    assert.deepEqual(read.ack, [...Array(read.values.length - 1).fill(0), 1]);
    return read.values.slice(1);
}

export function checkPeripheral(device, frames, {rtcSnapshot = false} = {}) {
    switch (device) {
    case 'ds1307': {
        const snapshot = [0x56, 0x34, 0x12, 5, 0x29, 2, 0x24];
        writeFrame(frames, 0x68, [0, ...(rtcSnapshot ? snapshot : [0x59, 0x59, 0x23, 4, 0x28, 2, 0x24])]);
        assert.deepEqual(readRegister(frames, 0x68, 0), rtcSnapshot ? snapshot : [0, 0, 0, 5, 0x29, 2, 0x24]);
        break;
    }
    case 'mcp23017': {
        writeFrame(frames, 0x20, [0x00, 0xfe]);
        writeFrame(frames, 0x20, [0x0c, 2]);
        const levels = frames.filter(frame => frame.values[0] === 0x41);
        assert.deepEqual(levels.map(frame => frame.values[1]), [3, 2]);
        assert.ok(levels.every(frame => frame.repeated));
        break;
    }
    case 'ds1621':
        writeFrame(frames, 0x48, [0xee]);
        assert.equal(readRegister(frames, 0x48, 0xac)[0] & 0x80, 0x80);
        assert.deepEqual(readRegister(frames, 0x48, 0xaa), [0xf5, 0x80]);
        writeFrame(frames, 0x48, [0x22]);
        break;
    case 'adxl345':
        writeFrame(frames, 0x53, [0x31, 0x0b]);
        writeFrame(frames, 0x53, [0x2d, 8]);
        assert.deepEqual(readRegister(frames, 0x53, 0x32), [64, 0, 128, 255, 0, 1]);
        break;
    case 'sht3x': {
        const send = frames[writeFrame(frames, 0x44, [0x24, 0])];
        const receive = frames.find(frame => frame.values[0] === 0x89);
        assert.equal(receive.repeated, false);
        assert.ok(receive.start - send.stop >= 15000, 'Wait at least 15 ms for the sample');
        assert.equal(receive.values.length, 7);
        assert.deepEqual(receive.ack, [0, 0, 0, 0, 0, 0, 1]);
        assert.deepEqual(frames.filter(frame => frame.ack[0]).map(frame => frame.values[0]), [0x8a]);
        break;
    }
    }
}
