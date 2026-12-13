/* SPDX-License-Identifier: MIT */
#ifndef CRISP_MICROBIT_V2_TIMER1_H
#define CRISP_MICROBIT_V2_TIMER1_H

#include <stdint.h>

#define REG(address) (*(volatile uint32_t *)(uintptr_t)(address))
#define TIMER1_START REG(0x40009000u)
#define TIMER1_STOP REG(0x40009004u)
#define TIMER1_CLEAR REG(0x4000900cu)
#define TIMER1_CAPTURE REG(0x40009040u)
#define TIMER1_MODE REG(0x40009504u)
#define TIMER1_BITMODE REG(0x40009508u)
#define TIMER1_PRESCALER REG(0x40009510u)
#define TIMER1_CC0 REG(0x40009540u)

static unsigned long microbit_micros(void *context)
{
    (void)context;
    TIMER1_CAPTURE = 1;
    return TIMER1_CC0;
}

static void microbit_timer_start(void)
{
    TIMER1_STOP = 1;
    TIMER1_MODE = 0;
    TIMER1_BITMODE = 3; /* 32-bit counter */
    TIMER1_PRESCALER = 4; /* 16 MHz / 16 */
    TIMER1_CLEAR = 1;
    TIMER1_START = 1;
}

#endif
