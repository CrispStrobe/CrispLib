/* SPDX-License-Identifier: MIT */
#ifdef __SDCC_mcs51
#include <8052.h>
#define SETB(bit) ((bit) = 1)
#define CLRB(bit) ((bit) = 0)
#define GETB(bit) (bit)
#else
#include <stc89.h>
#endif
#include <crisp/circuit.h>
#include <crisp/gpio.h>
#include <crisp/l293d_circuit.h>

/* STC89C52RC reset leaves the quasi-bidirectional Port 1 latch high.
 * Keep a shadow so a low external input never clears its output latch
 * when writing another pin. The provider owns Port 1 and Timer 0. */
static unsigned char port_latch = 0xff;
static unsigned char outputs;

static void drive(unsigned char mask, int high)
{
    if (high)
        port_latch |= mask;
    else
        port_latch &= (unsigned char)~mask;
    P1 = port_latch;
}

static int wait_ms(int milliseconds)
{
    /* 22.1184 MHz / 12, rounded to 1843 timer ticks per millisecond. */
    while (milliseconds-- > 0) {
        unsigned polls = 4096;
        CLRB(TR0);
        CLRB(ET0);
        TMOD = (TMOD & 0xf0) | 1;
        CLRB(TF0);
        TH0 = 0xf8;
        TL0 = 0xcd;
        SETB(TR0);
        while (!GETB(TF0) && --polls)
            ;
        CLRB(TR0);
        if (!polls)
            return -2;
    }
    return 0;
}

static unsigned char pin_mask(int pin)
{
    return pin >= 0 && pin < 8 ? (unsigned char)(1 << pin) : 0;
}

static int motor(int enable, int first, int second, int command)
{
    unsigned char en = pin_mask(enable);
    unsigned char a = pin_mask(first);
    unsigned char b = pin_mask(second);
    unsigned char pins = en | a | b;
    int levels = crisp_motor_levels(command);
    if (!en || !a || !b || en == a || en == b || a == b ||
        (outputs & pins) != pins || levels < 0)
        return -1;

    drive(en, 0);
    drive(a, levels & 2);
    drive(b, levels & 1);
    if (levels & 4)
        drive(en, 1);
    return 0;
}

int clcircuit(int service, int a, int b, int c, int d)
{
    unsigned char mask = pin_mask(a);
    switch (service) {
    case CL_CIRCUIT_MODE:
        if (!mask || b < 0 || b > 2 || c || d) return -1;
        if (b == 1) {
            drive(mask, 0);
            outputs |= mask;
        } else {
            outputs &= (unsigned char)~mask;
            drive(mask, 1);
        }
        return 0;
    case CL_CIRCUIT_WRITE:
        if (!(outputs & mask) || b < 0 || b > 1 || c || d) return -1;
        drive(mask, b);
        return 0;
    case CL_CIRCUIT_READ:
        return !mask || b || c || d ? -1 : (P1 & mask) != 0;
    case CL_CIRCUIT_WAIT:
        return a < 0 || b || c || d ? -1 : wait_ms(a);
    case CL_CIRCUIT_DEBOUNCE:
        return d ? -1 : crisp_gpio_debounce(a, b, c);
    case CL_CIRCUIT_MOTOR:
        return motor(a, b, c, d);
    case CL_CIRCUIT_L293D_BEGIN:
        return d ? -1 : crisp_l293d_begin(a, b, c);
    case CL_CIRCUIT_L293D_COMMAND:
        return c || d ? -1 : crisp_l293d_command(a, b);
    default:
        return -1;
    }
}
