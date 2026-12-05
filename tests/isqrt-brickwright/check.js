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
console.log("isqrt OK");
