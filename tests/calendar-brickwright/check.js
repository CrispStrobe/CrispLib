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
console.log("calendar OK");
