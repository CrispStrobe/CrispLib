/* SPDX-License-Identifier: MIT */
export function technicFrame (axes) {
    if (![4, 5].includes(axes.length) ||
        Array.from(axes).some(value => !Number.isInteger(value) || Math.abs(value) > 7)) {
        throw new RangeError('Expected four or five integer axes from -7 to 7.');
    }
    return 'TD' + String.fromCharCode(...Array.from(axes, value => 72 + value)) + '\n';
}
