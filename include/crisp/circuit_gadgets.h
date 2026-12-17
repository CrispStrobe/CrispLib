/* SPDX-License-Identifier: MIT */
/* Shared implementation for providers with GPIO and MCP3008 services. */
#ifndef CRISP_CIRCUIT_GADGETS_H
#define CRISP_CIRCUIT_GADGETS_H

#include <crisp/circuit.h>
#define CRISP_MEASURE_TMP36
#include <crisp/circuit_measurements.h>

#ifndef CRISP_GADGET_GPIO
static int gadget_mode(int pin, int mode)
{
    return clcircuit(CL_CIRCUIT_MODE, pin, mode, 0, 0);
}

static int gadget_write(int pin, int level)
{
    return clcircuit(CL_CIRCUIT_WRITE, pin, level, 0, 0);
}

static int gadget_read(int pin)
{
    return clcircuit(CL_CIRCUIT_READ, pin, 0, 0, 0);
}

#endif

static int gadget_distinct(int a, int b, int c)
{
    return a >= 0 && a <= 127 && b >= 0 && b <= 127 && c >= 0 && c <= 127 &&
        a != b && b != c && a != c;
}

static int gadget_output_low(int pin)
{
    int status = gadget_mode(pin, 1);
    return status ? status : gadget_write(pin, 0);
}

static int crisp_shift595(int data, int clk, int latch, int octet)
{
    int status, mask;

    if (!gadget_distinct(data, clk, latch) || octet < 0 || octet > 255) return -1;
    status = gadget_output_low(clk);
    if (!status) status = gadget_output_low(latch);
    if (!status) status = gadget_mode(data, 1);
    for (mask = 128; mask && !status; mask /= 2) {
        status = gadget_write(data, (octet & mask) != 0);
        if (!status) status = gadget_write(clk, 1);
        if (!status) status = gadget_write(clk, 0);
    }
    if (!status) status = gadget_write(latch, 1);
    return status ? status : gadget_write(latch, 0);
}

static int crisp_shift165(int data, int clk, int load)
{
    unsigned char samples[8];
    int status, index, bit, octet = 0;

    if (!gadget_distinct(data, clk, load)) return -1;
    status = gadget_mode(data, 0);
    if (!status) status = gadget_output_low(clk);
    if (!status) status = gadget_output_low(load);
    if (!status) status = gadget_write(load, 1);
    for (index = 0; index < 8 && !status; ++index) {
        bit = gadget_read(data);
        if (bit < 0) return bit;
        samples[index] = (unsigned char)bit;
        if (index != 7) {
            status = gadget_write(clk, 1);
            if (!status) status = gadget_write(clk, 0);
        }
    }
    if (status) return status;
    for (index = 0; index < 8; ++index)
        octet = octet * 2 + samples[index];
    return octet;
}

static int crisp_segment595(int data, int clk, int latch, int digit, int point)
{
    /* QA through QG connect to A through G. QH is the decimal point. */
    static const unsigned char glyphs[] = {
        0x3f, 0x06, 0x5b, 0x4f, 0x66, 0x6d, 0x7d, 0x07,
        0x7f, 0x6f, 0x77, 0x7c, 0x39, 0x5e, 0x79, 0x71, 0x00
    };

    if (digit < 0 || digit > 16 || point < 0 || point > 1)
        return -1;
    return crisp_shift595(data, clk, latch, glyphs[digit] | (point << 7));
}

static int gadget_scan_row(int pin, const int columns[4], void (*settle)(void))
{
    unsigned char samples[4];
    int col, reading, released, status = gadget_output_low(pin), mask = 0;

    if (!status && settle) settle();
    for (col = 0; col < 4 && !status; ++col) {
        reading = gadget_read(columns[col]);
        if (reading < 0) status = reading;
        else samples[col] = (unsigned char)reading;
    }
    released = gadget_mode(pin, 0);
    if (status) return status;
    if (released) return released;
    for (col = 0; col < 4; ++col)
        if (!samples[col]) mask |= 1 << col;
    return mask;
}

static int crisp_scan_keypad4(const int pins[8], void (*settle)(void))
{
    unsigned char closed[4];
    int row, col, status, key = 0;

    for (row = 0; row < 4; ++row) {
        status = gadget_mode(pins[row], 0);
        if (status) return status;
    }
    for (col = 0; col < 4; ++col) {
        status = gadget_mode(pins[4 + col], 2);
        if (status) return status;
    }
    for (row = 0; row < 4; ++row) {
        status = gadget_scan_row(pins[row], pins + 4, settle);
        if (status < 0) return status;
        closed[row] = (unsigned char)status;
    }
    for (row = 0; row < 4; ++row) {
        for (col = 0; col < 4; ++col) {
            if (!(closed[row] & (1 << col))) continue;
            if (key) return -2;
            key = row * 4 + col + 1;
        }
    }
    return key;
}

static int crisp_keypad4(int rows, int columns)
{
    int pins[8], i;

    if (rows < 0 || columns < 0 || rows > 124 || columns > 124 ||
        (rows <= columns + 3 && columns <= rows + 3)) return -1;
    for (i = 0; i < 4; ++i) {
        pins[i] = rows + i;
        pins[4 + i] = columns + i;
    }
    return crisp_scan_keypad4(pins, 0);
}

static int crisp_tmp36_mv(int channel, int ref_mv)
{
    int code;
    unsigned high_code, low_code, high_ref, low_ref, fraction;

    if (channel < 0 || channel > 7 || ref_mv < 1 || ref_mv > 5500) return -1;
#ifdef CRISP_GADGET_ADC_READ
    code = CRISP_GADGET_ADC_READ(channel);
#else
    code = clcircuit(CL_CIRCUIT_ADC_READ, channel, 1, 0, 0);
#endif
    if (code < 0) return code;

    /* Split the rounded product in base 32 so all terms fit in 16 bits. */
    high_code = (unsigned)code >> 5;
    low_code = code & 31;
    high_ref = (unsigned)ref_mv >> 5;
    low_ref = ref_mv & 31;
    fraction = high_code * low_ref + low_code * high_ref +
        ((low_code * low_ref + 512U) >> 5);
    return (int)(high_code * high_ref + (fraction >> 5));
}

/* Called only for the peripheral services. Unused operands must be zero. */
static int crisp_gpio_peripheral_service(int service, int a, int b, int c, int d)
{
    switch (service) {
    case CL_CIRCUIT_SHIFT595: return crisp_shift595(a, b, c, d);
    case CL_CIRCUIT_SHIFT165: return d ? -1 : crisp_shift165(a, b, c);
    case CL_CIRCUIT_SEGMENT595: return crisp_segment595(a, b, c, d, 0);
    case CL_CIRCUIT_SEGMENT595_POINT:
        return d < 0 || d > 33 ? -1 : crisp_segment595(a, b, c, d / 2, d % 2);
    case CL_CIRCUIT_KEYPAD4: return c || d ? -1 : crisp_keypad4(a, b);
    case CL_CIRCUIT_TMP36_MV: return c || d ? -1 : crisp_tmp36_mv(a, b);
    case CL_CIRCUIT_TMP36_DECI_C:
        return c || d ? CRISP_MEASUREMENT_UNAVAILABLE : crisp_tmp36_deci_c(crisp_tmp36_mv(a, b));
    case CL_CIRCUIT_TMP36_FROM_MV:
        return b || c || d ? CRISP_MEASUREMENT_UNAVAILABLE : crisp_tmp36_deci_c(a);
    default: return -1;
    }
}

#endif
