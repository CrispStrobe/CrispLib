// SPDX-License-Identifier: MIT
const divide = crispLib.ceilDiv;
for (const [numerator, denominator, expected] of vectors) {
    if (divide(numerator, denominator) !== expected) throw Error("ceilDiv vector " + [numerator, denominator]);
}
for (const wide of [32768, -1, 2 ** 32 + 1, 1 - 2 ** 32, Number.MAX_SAFE_INTEGER]) {
    if (divide(wide, 1) !== -1 || divide(1, wide) !== -1) throw Error("wide integer " + wide);
}
for (const value of [true, "1", 1.5, Infinity, NaN, 1n, undefined]) {
    for (const args of [[value, 1], [1, value]]) {
        try { divide(...args); } catch (error) {
            if (error instanceof TypeError) continue;
            throw error;
        }
        throw Error("accepted noninteger operand");
    }
}
const blocks = divide(32767, 128);
if (blocks !== 256 || divide(blocks, 16) !== 16) throw Error("batch calculation");
console.log("ceildiv OK");
