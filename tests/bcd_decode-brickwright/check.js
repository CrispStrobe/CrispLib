// SPDX-License-Identifier: MIT
const decode = crispLib.bcdDecode;
for (const [packed, expected] of vectors) {
    if (decode(packed) !== expected) throw Error("BCD vector " + packed);
}
const decimal = Array.from({length: 256}, () => -1);
for (let n = 0; n < 100; ++n) decimal[parseInt(String(n), 16)] = n;
for (let packed = 0; packed < decimal.length; ++packed) {
    if (decode(packed) !== decimal[packed]) throw Error("BCD byte " + packed);
}
for (const wide of [4294967297, -4294967295, Number.MAX_SAFE_INTEGER]) {
    if (decode(wide) !== -1) throw Error("integer narrowed to a byte");
}
for (const value of [true, 1.5, "42", null, NaN, Infinity, 1n]) {
    try { decode(value); } catch (error) {
        if (error instanceof TypeError) continue;
        throw error;
    }
    throw Error("invalid BCD type accepted");
}
// Read a clock register pair, then compose its decoded hours and minutes.
if (decode(0x23) * 60 + decode(0x59) !== 1439) throw Error("clock");
console.log("bcd_decode OK");
