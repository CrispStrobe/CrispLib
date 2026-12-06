// SPDX-License-Identifier: MIT
for (const [value, root] of vectors) {
    if (crispLib.isqrt(value) !== root) throw Error("isqrt vector " + value);
}
for (const value of [32768, -32768, 2 ** 32 + 4, 4 - 2 ** 32, Number.MAX_SAFE_INTEGER]) {
    if (crispLib.isqrt(value) !== -1) throw Error("out-of-range integer " + value);
}
for (const value of [false, "4", 2.5, NaN, Infinity, 4n, undefined]) {
    try { crispLib.isqrt(value); } catch (error) {
        if (error instanceof TypeError) continue;
        throw error;
    }
    throw Error("accepted non-integer " + String(value));
}
const checksum = crispLib.crc16(Array.from("123456789", c => c.charCodeAt(0)));
if (checksum !== 10673 || crispLib.isqrt(checksum) !== 103) throw Error("isqrt of CRC-16");
console.log("isqrt OK");
