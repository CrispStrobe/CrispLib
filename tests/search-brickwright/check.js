const search = crispLib.lowerBoundI16;
for (const [values, key, position, found] of vectors) {
    const actual = search(new Int16Array(values), key);
    if (actual.position !== position || actual.found !== found) throw Error("search vector mismatch");
}
const large = Array.from({length: 32767}, (_, i) => i);
const last = search(large, 32766);
if (last.position !== 32766 || !last.found) throw Error("maximum length failure");
const reentrant = [-9, 4, 6];
Object.defineProperty(reentrant, 1, {get() { search([1, 2, 3], 2); return 4; }});
if (!search(reentrant, 4).found) throw Error("nested search failure");
for (const invoke of [() => search([true], 0), () => search([32768], 0),
    () => search([], -32769), () => search([1.5], 1), () => search(Array(32768), 0)]) {
    try { invoke(); } catch (error) { if (error instanceof RangeError) continue; throw error; }
    throw new Error("invalid input accepted");
}
console.log("search OK");
