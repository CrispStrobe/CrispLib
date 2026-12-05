// SPDX-License-Identifier: MIT
for (const [name, text, capacity, expected] of jsonVectors) {
    const actual = crispLib.jsonTokens(text, capacity);
    if (actual !== expected) throw Error(name + " expected " + expected + ", got " + actual);
}
for (const [text, capacity, expected] of [
    [" ".repeat(125) + "[]", 1, 1], [" ".repeat(126) + "[]", 1, -4],
    ['["\u0100"]', 2, -1], ["[]", 2 ** 32 + 1, -4], ["[]", -(2 ** 32), -4]
]) {
    if (crispLib.jsonTokens(text, capacity) !== expected) throw Error("worker argument boundary");
}
for (const [text, capacity] of [[12, 1], ["[]", true], ["[]", 1.5], ["[]", undefined]]) {
    try { crispLib.jsonTokens(text, capacity); } catch (error) {
        if (error instanceof TypeError) continue;
        throw error;
    }
    throw Error("expected TypeError");
}
const nested = '{"names":["Ada"]}';
const wantFields = [[1, 0, 17, 1], [3, 2, 7, 1], [2, 9, 16, 1], [3, 11, 14, 0]];
for (const [index, fields] of wantFields.entries()) {
    for (const [field, expected] of fields.entries()) {
        if (crispLib.jsonTokenField(nested, index, field) !== expected) throw Error("token field");
    }
}
const start = crispLib.jsonTokenField(nested, 3, 1);
const end = crispLib.jsonTokenField(nested, 3, 2);
if (nested.slice(start, end) !== "Ada") throw Error("nested value");
for (const [text, index, field, expected] of [
    ["[]", 1, 0, -4], ["[]", -1, 0, -4], ["[]", 0, 4, -4], ["[]", 2 ** 32, 0, -4],
    ["[", 0, 0, -2], ["[}", 0, 0, -1], ["[".repeat(13), 0, 0, -3]
]) {
    if (crispLib.jsonTokenField(text, index, field) !== expected) throw Error("field error");
}
try { crispLib.jsonTokenField("[]", false, 0); throw Error("expected TypeError"); }
catch (error) { if (!(error instanceof TypeError)) throw error; }
// Decode a JSON array and use its token count in the other four modules.
const bytes = new Uint8Array(5);
if (crispLib.hexDecodeInto("5B312C325D", bytes) !== 5) throw Error("hex");
const count = crispLib.jsonTokens(String.fromCharCode(...bytes), 3);
const values = [count, 0, 1];
crispLib.sortI16(values, 0, 3);
const hit = crispLib.lowerBoundI16(values, count);
if (count !== 3 || !hit.found || hit.position !== 2 || crispLib.prngNext(count) !== 513 ||
    crispLib.crc16([count]) !== 53651) throw Error("six-module program");
console.log("json OK");
