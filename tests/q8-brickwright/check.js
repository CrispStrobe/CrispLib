// SPDX-License-Identifier: MIT
for (const [a, b, raw] of q8Vectors) {
    const result = crispLib.q8MulSat(a, b);
    if (result !== raw) throw Error('q8MulSat(' + a + ', ' + b + ') returned ' + result);
}
for (const [input, exception] of [
    [32768, RangeError], [-32769, RangeError], [2 ** 48, RangeError],
    [0.5, TypeError], [true, TypeError], ['256', TypeError], [NaN, TypeError]
]) {
    for (const args of [[input, 256], [256, input]]) {
        try { crispLib.q8MulSat(...args); } catch (error) {
            if (error instanceof exception) continue;
            throw error;
        }
        throw Error('invalid Q8 operand accepted');
    }
}

// Decode a configured JSON array and multiply its token count by 0.5.
const hex = crispLib.iniLookup('[demo]\npayload=5B312C325D', 'demo', 'payload');
const bytes = new Uint8Array(5);
if (crispLib.hexDecodeInto(hex, bytes) !== 5) throw Error('decoded length');
const count = crispLib.jsonTokens(String.fromCharCode(...bytes), 3);
const raw = crispLib.q8MulSat(count * 256, 128);
const values = [513, raw, -256];
crispLib.sortI16(values, 0, values.length);
const hit = crispLib.lowerBoundI16(values, raw);
if (raw !== 384 || !hit.found || hit.position !== 1 ||
    crispLib.prngNext(hit.position) !== 171 || crispLib.crc16([raw & 255]) !== 28792) {
    throw Error('eight-module program');
}
console.log('q8 OK');
