/* SPDX-License-Identifier: MIT */
#ifndef CRISP_UNO_KIT_TIMER1_H
#define CRISP_UNO_KIT_TIMER1_H

/* Read TCNT1L first to latch TCNT1H. Uno kit startup sets 2 MHz. */
static unsigned short uno_kit_timer_ticks(void)
{
    unsigned short low = *(volatile unsigned char *)0x84;
    return (unsigned short)(low | (unsigned short)*(volatile unsigned char *)0x85 << 8);
}

/* Slice waits below the modulo-16-bit Timer 1 interval. */
static void uno_kit_timer_wait_us(void *context, unsigned int us)
{
    unsigned short start, slice;
    (void)context;
    while (us) {
        slice = us > 10000u ? 10000u : (unsigned short)us;
        start = uno_kit_timer_ticks();
        while ((unsigned short)(uno_kit_timer_ticks() - start) < 2u * slice) {}
        us -= slice;
    }
}

#endif
