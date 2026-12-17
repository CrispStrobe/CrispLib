/* SPDX-License-Identifier: MIT */
#ifndef CRISP_CIRCUIT_DIGITAL_H
#define CRISP_CIRCUIT_DIGITAL_H

#include <crisp/circuit.h>

enum crisp_circuit_digital_operation {
    CRISP_DIGITAL_BIT = 0,
    CRISP_DIGITAL_SET_BIT,
    CRISP_DIGITAL_MASK,
    CRISP_DIGITAL_BUTTON_LEVEL,
    CRISP_DIGITAL_BUTTON_EVENT,
    CRISP_DIGITAL_KEYPAD_DEBOUNCE,
    CRISP_DIGITAL_KEYPAD_STABLE,
    CRISP_DIGITAL_KEYPAD_PRESSED,
    CRISP_DIGITAL_KEYPAD_RELEASED,
    CRISP_DIGITAL_KEYPAD_ASCII
};

#define CRISP_KEYPAD_POSITIONS 17
#define CRISP_KEYPAD_STATE_STRIDE 289

#ifdef CRISP_DIGITAL_KEYS
/* A caller owns the key state. Two base-17 digits hold the stable and
 * candidate positions, and the next digit counts consecutive scans. */
static int crisp_keypad_debounce(int state, int encoded_scan, int samples)
{
    int stable, candidate, count, key;

    if (samples < 1 || samples > 16 || state < 0 ||
        state >= samples * CRISP_KEYPAD_STATE_STRIDE ||
        encoded_scan < 0 || encoded_scan == 1 || encoded_scan > 18)
        return -1;

    stable = state % CRISP_KEYPAD_POSITIONS;
    key = encoded_scan - 2;
    if (encoded_scan == 0 || key == stable)
        return stable;

    candidate = state / CRISP_KEYPAD_POSITIONS % CRISP_KEYPAD_POSITIONS;
    count = candidate == key ? state / CRISP_KEYPAD_STATE_STRIDE + 1 : 1;
    return count == samples ? key :
        stable + key * CRISP_KEYPAD_POSITIONS + count * CRISP_KEYPAD_STATE_STRIDE;
}

#endif

static int crisp_circuit_digital(int operation, int a, int b, int c)
{
#ifdef CRISP_DIGITAL_BITS
    unsigned mask;
#endif
#if defined(CRISP_DIGITAL_KEYS) || defined(CRISP_DIGITAL_BUTTON)
    int previous, current;
#endif
#ifdef CRISP_DIGITAL_KEYS
    /* ASCII for the common 4x4 arrangement 123A / 456B / 789C / *0#D. */
    static const unsigned char keys[] =
        {0, 49, 50, 51, 65, 52, 53, 54, 66, 55, 56, 57, 67, 42, 48, 35, 68};
#endif

    switch (operation) {
#ifdef CRISP_DIGITAL_BITS
    case CRISP_DIGITAL_BIT:
    case CRISP_DIGITAL_SET_BIT:
        if (a < 0 || a > 255 || b < 0 || b > 7 || c < 0 || c > 1)
            return -1;
        mask = 1U << b;
        if (operation == CRISP_DIGITAL_BIT) return c ? -1 : (a & mask) != 0;
        return (int)(c ? a | mask : a & ~mask);
    case CRISP_DIGITAL_MASK:
        if (a < 0 || a > 255 || b < 0 || b > 255 || c < 0 || c > 255)
            return -1;
        return (a & ~b) | (c & b);
#endif
#ifdef CRISP_DIGITAL_BUTTON
    case CRISP_DIGITAL_BUTTON_LEVEL:
        return a < 0 || a > 509 || b || c ? -1 : a % 2;
    case CRISP_DIGITAL_BUTTON_EVENT:
        if (a < 0 || a > 509 || b < 0 || b > 509 || c) return -1;
        previous = a % 2;
        current = b % 2;
        return previous == current ? 0 : current ? 1 : 2;
#endif
#ifdef CRISP_DIGITAL_KEYS
    case CRISP_DIGITAL_KEYPAD_DEBOUNCE:
        return crisp_keypad_debounce(a, b, c);
    case CRISP_DIGITAL_KEYPAD_STABLE:
        return a < 0 || a >= 16 * CRISP_KEYPAD_STATE_STRIDE || b || c ? -1 :
            a % CRISP_KEYPAD_POSITIONS;
    case CRISP_DIGITAL_KEYPAD_PRESSED:
    case CRISP_DIGITAL_KEYPAD_RELEASED:
        if (a < 0 || a >= 16 * CRISP_KEYPAD_STATE_STRIDE ||
            b < 0 || b >= 16 * CRISP_KEYPAD_STATE_STRIDE || c)
            return -1;
        previous = a % CRISP_KEYPAD_POSITIONS;
        current = b % CRISP_KEYPAD_POSITIONS;
        if (previous == current) return 0;
        return operation == CRISP_DIGITAL_KEYPAD_PRESSED ? current : previous;
    case CRISP_DIGITAL_KEYPAD_ASCII:
        return a < 0 || a >= CRISP_KEYPAD_POSITIONS || b || c ? -1 : keys[a];
#endif
    default:
        return -1;
    }
}

#endif
