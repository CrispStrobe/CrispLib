// SPDX-License-Identifier: MIT
for (const [name, source, capacity, status, expected] of base64Vectors) {
    const storage = new Uint8Array(capacity + 2).fill(73);
    const output = storage.subarray(1, capacity + 1);
    const want = storage.slice();
    want.set(expected, 1);
    let actual = 0;
    try {
        const written = crispLib.base64DecodeInto(source, output);
        if (written !== expected.length) throw Error(name + ": returned length " + written);
    } catch (error) {
        if (error instanceof SyntaxError) actual = 1;
        else if (error instanceof RangeError) actual = 2;
        else throw error;
    }
    if (actual !== status || String(want) !== String(storage)) throw Error(name + ": status or output");
}
const maximum = new Uint8Array(49149);
if (crispLib.base64DecodeInto("////".repeat(16383), maximum) !== maximum.length ||
    !maximum.every(b => b === 255)) throw Error("maximum length");
for (const [source, out, kind] of [["A".repeat(65533), maximum, RangeError],
    ["\u0141AAA", maximum, SyntaxError], [42, maximum, TypeError], ["AAAA", [], TypeError]]) {
    try { crispLib.base64DecodeInto(source, out); } catch (error) {
        if (error instanceof kind) continue;
        throw error;
    }
    throw Error("expected " + kind.name);
}
const encodedPayload = crispLib.iniLookup("[wire]\nvalue=AID/", "wire", "value");
const payload = new Uint8Array(3);
if (crispLib.base64DecodeInto(encodedPayload, payload) !== 3 || crispLib.crc16(payload) !== 51700) {
    throw Error("CRC of decoded payload");
}
console.log("base64 OK");
