// SPDX-License-Identifier: MIT
const count = crispLib.popcount16;
for (const [high, low, expected] of vectors) {
    if (count(high, low) !== expected) throw Error("popcount16 vector " + [high, low]);
}
for (const value of [256, -1, 4294967297, -4294967295, Number.MAX_SAFE_INTEGER]) {
    if (count(value, 0) !== -1 || count(0, value) !== -1) throw Error("wide integer narrowed");
}
for (const value of [false, 0.5, "1", undefined, NaN, Infinity, 1n]) {
    for (const pair of [[value, 1], [1, value]]) {
        try { count(...pair); } catch (error) {
            if (error instanceof TypeError) continue;
            throw error;
        }
        throw Error("accepted non-integer " + String(value));
    }
}
const crc = crispLib.crc16(Array.from("123456789", c => c.charCodeAt(0)));
if (crc !== 0x29b1 || count(crc >> 8, crc & 255) !== 7) throw Error("bits in CRC");
console.log("popcount16 OK");
