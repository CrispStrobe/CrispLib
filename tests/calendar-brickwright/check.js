// SPDX-License-Identifier: MIT
for (const [year, month, days] of calendarVectors) {
    const actual = crispLib.daysInMonth(year, month);
    if (actual !== days) throw Error("month length for " + year + "/" + month + ": " + actual);
}
for (const [year, month] of [[4294969296, 2], [2000, 4294967298], [-4294965296, 2]]) {
    if (crispLib.daysInMonth(year, month) !== 0) throw Error("wide argument wrapped");
}
for (const args of [[2000.5, 2], [true, 2], [2000, "2"], [2000, null], [NaN, 2], [2000]]) {
    try { crispLib.daysInMonth(...args); } catch (e) {
        if (e instanceof TypeError) continue;
        throw e;
    }
    throw Error("invalid arguments accepted");
}
if (crispLib.prngNext(crispLib.daysInMonth(2000, 2)) !== 4959) throw Error("calendar-seeded PRNG");
for (const [year, month, day, expected] of dateVectors) {
    const actual = crispLib.dateValid(year, month, day);
    if (actual !== expected) throw Error("date validity for " + [year, month, day] + ": " + actual);
}
for (const args of [[2 ** 32 + 2000, 2, 29], [2000, 2 ** 32 + 2, 29], [2000, 2, 2 ** 32 + 29],
                    [2000, 2, 29 - 2 ** 32]]) {
    if (crispLib.dateValid(...args) !== 0) throw Error("wide date argument wrapped");
}
for (const args of [[2000, 2, 1.5], [false, 2, 1], [2000, "2", 1], [2000, 2], [0, 0, null]]) {
    try { crispLib.dateValid(...args); } catch (e) {
        if (e instanceof TypeError) continue;
        throw e;
    }
    throw Error("noninteger date argument accepted");
}
const lastDay = crispLib.daysInMonth(1900, 2);
if (crispLib.dateValid(1900, 2, lastDay) !== 1 || crispLib.dateValid(1900, 2, lastDay + 1) !== 0) {
    throw Error("calendar composition");
}
console.log("calendar OK");
