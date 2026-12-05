// SPDX-License-Identifier: MIT
for (const [name, source, expected] of vectors) {
    const guarded = Uint8Array.from([170, ...source, 85]);
    if (crispLib.hexEncode(guarded.subarray(1, -1)) !== expected ||
        String(guarded) !== [170, ...source, 85].join()) throw Error(name);
}
const all = Uint8Array.from({length: 256}, (_, i) => i);
const text = crispLib.hexEncode(all);
if (text !== Array.from(all, n => n.toString(16).padStart(2, "0")).join("")) throw Error("alphabet");
const copy = new Uint8Array(all.length);
if (crispLib.hexDecodeInto(text, copy) !== all.length || String(copy) !== String(all)) throw Error("round trip");
if (crispLib.hexEncode(new Uint8Array(32767).fill(205)) !== "cd".repeat(32767)) throw Error("maximum");
for (const [invalid, kind] of [[new Uint8Array(32768), RangeError], [[1], TypeError], ["01", TypeError]]) {
    try { crispLib.hexEncode(invalid); } catch (error) {
        if (error instanceof kind) continue;
        throw error;
    }
    throw Error("invalid input accepted");
}
console.log("hex_encode OK");
