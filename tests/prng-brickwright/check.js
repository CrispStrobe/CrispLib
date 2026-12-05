// SPDX-License-Identifier: MIT
const next = crispLib.prngNext;
for (const [seed, expected] of vectors) {
    if (next(seed) !== expected) throw Error("PRNG vector " + seed);
}
for (const seed of [4294967297, -4294967295, Number.MAX_SAFE_INTEGER]) {
    if (next(seed) !== 0) throw Error("wide integer narrowed to a seed");
}
for (const seed of [false, 3.5, "1", undefined, NaN, Infinity, 1n]) {
    try { next(seed); } catch (error) {
        if (error instanceof TypeError) continue;
        throw error;
    }
    throw Error("non-integer Number accepted");
}
let state = 1;
const samples = [];
for (let i = 0; i < 4; i++) {
    state = next(state);
    samples.push(state);
}
if (next(1) !== 171 || String(samples) !== "171,29241,5826,27638") throw Error("sequence");
crispLib.sortI16(samples, 0, samples.length);
const hit = crispLib.lowerBoundI16(samples, 5826);
if (!hit.found || hit.position !== 1 || crispLib.crc16(samples.map(n => n % 256)) !== 9763) {
    throw Error("PRNG output did not compose with sort, search and CRC");
}
console.log("prng OK");
