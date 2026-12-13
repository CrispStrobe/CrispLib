/* SPDX-License-Identifier: MIT */
/* Shared implementation for providers with GPIO and MCP3008 services. */
#ifndef CRISP_CIRCUIT_GADGETS_H
#define CRISP_CIRCUIT_GADGETS_H

#include <crisp/circuit.h>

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
    int status, index, bit, octet = 0;

    if (!gadget_distinct(data, clk, load)) return -1;
    status = gadget_mode(data, 0);
    if (!status) status = gadget_output_low(clk);
    if (!status) status = gadget_output_low(load);
    if (!status) status = gadget_write(load, 1);
    for (index = 0; index < 8 && !status; ++index) {
        bit = gadget_read(data);
        if (bit < 0) return bit;
        octet = octet * 2 + bit;
        if (index != 7) {
            status = gadget_write(clk, 1);
            if (!status) status = gadget_write(clk, 0);
        }
    }
    return status ? status : octet;
}

static int crisp_segment595(int data, int clk, int latch, int digit)
{
    /* QA through QG connect to A through G. QH is the decimal point. */
    static const unsigned char glyphs[] = {
        0x3f, 0x06, 0x5b, 0x4f, 0x66, 0x6d, 0x7d, 0x07,
        0x7f, 0x6f, 0x77, 0x7c, 0x39, 0x5e, 0x79, 0x71, 0x00
    };

    return digit < 0 || digit > 16 ? -1 : crisp_shift595(data, clk, latch, glyphs[digit]);
}

static int crisp_keypad4(int rows, int columns)
{
    int row, col, status, released, value, key = 0;

    if (rows < 0 || columns < 0 || rows > 124 || columns > 124 ||
        (rows <= columns + 3 && columns <= rows + 3)) return -1;
    for (row = 0; row < 4; ++row) {
        status = gadget_mode(rows + row, 0);
        if (status) return status;
    }
    for (col = 0; col < 4; ++col) {
        status = gadget_mode(columns + col, 2);
        if (status) return status;
    }
    for (row = 0; row < 4; ++row) {
        status = gadget_output_low(rows + row);
        for (col = 0; col < 4 && !status; ++col) {
            value = gadget_read(columns + col);
            if (value < 0) status = value;
            else if (!value) {
                if (key) status = -2;
                else key = row * 4 + col + 1;
            }
        }
        released = gadget_mode(rows + row, 0);
        if (status || released) return status ? status : released;
    }
    return key;
}

static int crisp_tmp36_mv(int channel, int ref_mv)
{
    int code;

    if (channel < 0 || channel > 7 || ref_mv < 1 || ref_mv > 5500) return -1;
    code = clcircuit(CL_CIRCUIT_ADC_READ, channel, 1, 0, 0);
    return code < 0 ? code : (int)((code * (long)ref_mv + 512L) / 1024L);
}

#endif
