/* SPDX-License-Identifier: MIT */
#define CRISP_DIGITAL_BITS
#define CRISP_DIGITAL_KEYS
#include <crisp/circuit_digital.h>
#include "board.h"
#define CRISP_MEASURE_ADC
#include <crisp/circuit_gadgets.h>

#ifdef CRISP_Z80_KEYPAD
extern void crisp_latch_write(int levels);
extern unsigned crisp_latch_read(void);

/* Q4–Q7 operate low-side switches. The keypad rows float when off. */
static int keypad_row_mask(int pin)
{
    return pin >= 16 && pin <= 19 ? 1 << (pin - 12) : 0;
}
#else
#include "spi-latch.h"
static struct crisp_spi_bus spi;
static int initialized;

static unsigned shift_mask(int pin)
{
    switch (pin) {
    case 8: return 1;   /* Q0, shift and SPI clock */
    case 9: return 2;   /* Q1, 595 SER and SPI MOSI */
    case 16: return 16; /* Q4, 595 storage clock */
    case 17: return 32; /* Q5, 165 active-low parallel load */
    default: return 0;
    }
}

static int set_shift_pin(int pin, int level)
{
    unsigned mask = shift_mask(pin);
    if (!mask || level < 0 || level > 1)
        return -1;
    latch = level ? latch | mask : latch & ~mask;
    crisp_latch_write(latch);
    return 0;
}
#endif

int clcircuit(int service, int a, int b, int c, int d)
{
#ifndef CRISP_Z80_KEYPAD
    if (!initialized) {
        latch = SELECTS_IDLE;
        crisp_latch_write(latch);
        initialized = 1;
    }
#endif
    switch (service) {
    case CL_CIRCUIT_DIGITAL_VALUE:
        return crisp_circuit_digital(a, b, c, d);
#ifdef CRISP_Z80_KEYPAD
    case CL_CIRCUIT_MODE:
        if (c || d) return -1;
        if (keypad_row_mask(a) && (b == 0 || b == 1)) {
            crisp_latch_write(b == 1 ? keypad_row_mask(a) : 0);
            return 0;
        }
        /* C0–C3 have external pull-ups and feed the input buffer. */
        return a >= 12 && a <= 15 && b == 2 ? 0 : -1;
    case CL_CIRCUIT_WRITE:
        if (c || d || b || !keypad_row_mask(a)) return -1;
        crisp_latch_write(keypad_row_mask(a));
        return 0;
    case CL_CIRCUIT_READ:
        return a < 12 || a > 15 || b || c || d ? -1 :
            (crisp_latch_read() & (1u << (a - 12))) != 0;
    case CL_CIRCUIT_KEYPAD4:
        return a != 16 || b != 12 || c || d ? -1 : crisp_keypad4(a, b);
#else
    case CL_CIRCUIT_MODE:
        if (c || d) return -1;
        return b == 1 ? set_shift_pin(a, 0) : a == 13 && b == 0 ? 0 : -1;
    case CL_CIRCUIT_WRITE:
        return c || d ? -1 : set_shift_pin(a, b);
    case CL_CIRCUIT_READ:
        return a != 13 || b || c || d ? -1 : (crisp_latch_read() & 8) != 0;
    case CL_CIRCUIT_SHIFT595:
        return crisp_shift595(a, b, c, d);
    case CL_CIRCUIT_SHIFT165:
        return d ? -1 : crisp_shift165(a, b, c);
    case CL_CIRCUIT_SEGMENT595:
        return crisp_segment595(a, b, c, d, 0);
    case CL_CIRCUIT_SEGMENT595_POINT:
        return d < 0 || d > 33 ? -1 : crisp_segment595(a, b, c, d / 2, d % 2);
    case CL_CIRCUIT_TMP36_DECI_C:
    case CL_CIRCUIT_TMP36_FROM_MV:
    case CL_CIRCUIT_TMP36_MV:
        return c || d ? -1 : crisp_tmp36_mv(a, b);
    case CL_CIRCUIT_SPI_PINS:
        return a != SPI_CLOCK || b != SPI_MOSI || c != 11 ? -1 : bind_spi(&spi, c, d);
    case CL_CIRCUIT_ADC_MV:
        if (b < 1 || b > 5500 || c || d) return -1;
        return crisp_adc_scale_mv(crisp_mcp3008_read(&spi, a, 1), b);
    case CL_CIRCUIT_ADC_READ:
        return c || d ? -1 : crisp_mcp3008_read(&spi, a, b);
#endif
    case CL_CIRCUIT_WAIT:
        return b || c || d ? -1 : wait_ms(0, a);
    default:
        return -1;
    }
}
