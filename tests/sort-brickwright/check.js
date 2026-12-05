// SPDX-License-Identifier: MIT
const sort = crispLib.sortI16;
for (const [input, first, limit, expected] of vectors) {
    for (const values of [Array.from(input), new Int16Array(input)]) {
        const ret = sort(values, first, limit);
        if (ret !== undefined || String(values) !== String(expected)) throw Error("sort vector mismatch");
    }
}
const storage = new Int16Array([18, 3, 2, 1, -18]);
sort(storage.subarray(1, 4), 0, 3);
if (String(storage) !== "18,1,2,3,-18") throw Error("typed array view bounds");
const large = Array.from({length: 32767}, (_, i) => 32766 - i);
sort(large, 0, large.length);
if (!large.every((value, index) => value === index)) throw Error("maximum length sort");
const bad = [8, 6, 4, 2];
for (const [first, limit] of [[-1, 3], [2, 1], [1, 5], [1.5, 3], [true, 3]]) {
    try { sort(bad, first, limit); } catch (error) {
        if (error instanceof RangeError && String(bad) === "8,6,4,2") continue;
        throw error;
    }
    throw Error("bad range accepted");
}
for (const values of [[3, 1, true], [3, 1, 3.5], [3, 1, -32769], [3, 1, 32768], Array(32768)]) {
    try { sort(values, 0, 2); } catch (error) {
        if (error instanceof RangeError && (values.length > 32767 || values[0] === 3)) continue;
        throw error;
    }
    throw Error("invalid element or length accepted");
}
for (const values of [[3, , 1], Object.defineProperty([3, 2, 1], 2, {writable: false}),
    Object.defineProperty([3, 2, 1], 2, {get() { throw Error("accessor invoked"); }})]) {
    try { sort(values, 0, 3); } catch (error) {
        if (error instanceof TypeError && values[0] === 3) continue;
        throw error;
    }
    throw Error("non-writable range, sparse array or accessor accepted");
}
const readings = [9, -2, 6, -2];
sort(readings, 0, readings.length);
const hit = crispLib.lowerBoundI16(readings, -2);
if (String(readings) !== "-2,-2,6,9" || hit.position !== 0 || !hit.found) {
    throw Error("search after sorting the same array");
}
if (crispLib.crc16([49]) !== 51074) throw Error("CRC after sort and search");
console.log("sort OK");
