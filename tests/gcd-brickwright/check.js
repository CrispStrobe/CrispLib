// SPDX-License-Identifier: MIT
const gcd = crispLib.gcd;
for (const [a, b, expected] of vectors) {
    if (gcd(a, b) !== expected || gcd(b, a) !== expected) throw Error("gcd vector " + [a, b]);
}
for (const value of [32768, 4294967297, -4294967295, Number.MAX_SAFE_INTEGER]) {
    if (gcd(value, 1) !== -1 || gcd(1, value) !== -1) throw Error("wide integer narrowed");
}
for (const value of [false, 3.5, "1", undefined, NaN, Infinity, 1n]) {
    for (const pair of [[value, 1], [1, value]]) {
        try { gcd(...pair); } catch (error) {
            if (error instanceof TypeError) continue;
            throw error;
        }
        throw Error("invalid gcd operand accepted");
    }
}
if (gcd(crispLib.prngNext(1), 72) !== 9) throw Error("GCD of PRNG output");
console.log("gcd OK");
