// SPDX-License-Identifier: MIT
for (const [name, source, expected] of vectors) {
    const original = Uint8Array.from([170, ...source, 85]);
    const input = original.subarray(1, original.length - 1);
    if (crispLib.base64Encode(input) !== expected || String(original) !== [170, ...source, 85].join()) {
        throw Error(name + ": encoding or input preservation");
    }
}
const maximum = new Uint8Array(49149).fill(255);
if (crispLib.base64Encode(maximum) !== "////".repeat(16383)) throw Error("maximum length");
for (const [input, kind] of [[new Uint8Array(49150), RangeError], ["A", TypeError], [[255], TypeError]]) {
    try { crispLib.base64Encode(input); } catch (error) {
        if (error instanceof kind) continue;
        throw error;
    }
    throw Error("invalid input accepted");
}

const hex = crispLib.iniLookup("[demo]\npayload=5B312C325D", "demo", "payload");
const json = new Uint8Array(5);
if (crispLib.hexDecodeInto(hex, json) !== 5) throw Error("hex length");
const encoded = crispLib.base64Encode(json);
const decoded = new Uint8Array(5);
if (encoded !== "WzEsMl0=" || crispLib.base64DecodeInto(encoded, decoded) !== 5) throw Error("Base64 JSON");
const count = crispLib.jsonTokens(String.fromCharCode(...decoded), 3);
const raw = crispLib.q8MulSat(count * 256, 128);
const values = [513, raw, -256];
crispLib.sortI16(values, 0, values.length);
const hit = crispLib.lowerBoundI16(values, raw);
if (raw !== 384 || !hit.found || hit.position !== 1 ||
    crispLib.prngNext(hit.position) !== 171 || crispLib.crc16([raw & 255]) !== 28792) {
    throw Error("ten-module program");
}
console.log("base64_encode OK");
