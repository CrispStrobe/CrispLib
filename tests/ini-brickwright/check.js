// SPDX-License-Identifier: MIT
const lookup = crispLib.iniLookup;
const document = '; display settings\r\n[ui]\r\ncolor = blue\r\ncolor = green\r\n';
for (const [args, expected] of [
    [[document, 'ui', 'color', 4], 'blue'], [[document, 'ui', 'color', 3], -3],
    [[document, '', 'color'], -2], [[document + 'broken', 'ui', 'color'], -1],
    [['x=', '', 'x', 0], ''], [['x=', '', 'y', 0], -2],
    [['x=1', '', 'x\ny'], -1], [['x=1', '\nx', 'x'], -1],
    [['x=☃', '', 'x'], -1], [['x=\0', '', 'x'], -1],
    [['x=1', '', 'x', 2 ** 32], -4], [['x=' + 'z'.repeat(122), '', 'x'], 'z'.repeat(122)],
    [['x=' + 'z'.repeat(123), '', 'x'], -4]
]) {
    const result = lookup(...args);
    if (result !== expected) throw Error('iniLookup returned ' + JSON.stringify(result));
}
for (const args of [[null, '', 'x'], ['x=1', '', 'x', true], ['x=1', 2, 'x']]) {
    try { lookup(...args); } catch (error) { if (error instanceof TypeError) continue; throw error; }
    throw Error('expected TypeError');
}
// Read an encoded JSON array from INI and pass its token count through four micro modules.
const hex = lookup('[demo]\npayload=5B312C325D', 'demo', 'payload', 10);
const bytes = new Uint8Array(5);
if (crispLib.hexDecodeInto(hex, bytes) !== 5) throw Error('decoded length');
const count = crispLib.jsonTokens(String.fromCharCode(...bytes), 3);
const values = [count, 0, 1];
crispLib.sortI16(values, 0, 3);
const hit = crispLib.lowerBoundI16(values, count);
if (count !== 3 || !hit.found || hit.position !== 2 || crispLib.prngNext(count) !== 513 ||
    crispLib.crc16([count]) !== 53651) throw Error('seven-module program');
console.log('ini OK');
