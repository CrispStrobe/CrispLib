// SPDX-License-Identifier: MIT
const update = crispLib.crc8Update;
for (const [state, octet, expected] of vectors) {
    if (update(state, octet) !== expected) throw Error('CRC-8 vector ' + [state, octet]);
}
for (const wide of [2 ** 32 + 1, -(2 ** 32), 2 ** 85]) {
    if (update(wide, 0) !== -1 || update(0, wide) !== -1) throw Error('wide CRC-8 input');
}
for (const invalid of [true, null, 0.5, '65', NaN]) {
    for (const args of [[invalid, 0], [0, invalid]]) {
        try { update(...args); } catch (error) {
            if (error instanceof TypeError) continue;
            throw error;
        }
        throw Error('accepted invalid CRC-8 type');
    }
}
const bytes = new Uint8Array(9);
if (crispLib.base64DecodeInto("MTIzNDU2Nzg5", bytes) !== 9 ||
    bytes.reduce(update, 0) !== 244 || update(244, 244) !== 0) throw Error('CRC-8 check and residue');
console.log('crc8 OK');
