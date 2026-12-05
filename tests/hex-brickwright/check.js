// SPDX-License-Identifier: MIT
for (const [name, source, capacity, status, expected] of hexVectors) {
    const storage = new Uint8Array(capacity + 2).fill(73);
    const output = storage.subarray(1, capacity + 1);
    const want = storage.slice();
    want.set(expected, 1);
    let actual = 0;
    try {
        const written = crispLib.hexDecodeInto(source, output);
        if (written !== expected.length) throw Error(name + ": returned length " + written);
    } catch (error) {
        if (error instanceof SyntaxError) actual = 1;
        else if (error instanceof RangeError) actual = 2;
        else throw error;
    }
    if (actual !== status || String(want) !== String(storage)) throw Error(name + ": status or output");
}
const maximum = new Uint8Array(32767);
if (crispLib.hexDecodeInto("fE".repeat(maximum.length), maximum) !== maximum.length ||
    !maximum.every(x => x === 254)) throw Error("maximum length");
for (const [source, out, kind] of [["AA".repeat(32768), maximum, RangeError],
    ["\u0130F", maximum, SyntaxError], [42, maximum, TypeError], ["00", [], TypeError]]) {
    try { crispLib.hexDecodeInto(source, out); } catch (error) {
        if (error instanceof kind) continue;
        throw error;
    }
    throw Error("expected " + kind.name);
}
const bytes = new Uint8Array(4);
if (crispLib.hexDecodeInto("0100FF80", bytes) !== 4) throw Error("composed decoder");
const values = Array.from(bytes);
crispLib.sortI16(values, 0, values.length);
const hit = crispLib.lowerBoundI16(values, 128);
if (!hit.found || hit.position !== 2 || crispLib.prngNext(values[1]) !== 171 ||
    crispLib.crc16(bytes) !== 24579) throw Error("composed calls");
console.log("hex OK");
