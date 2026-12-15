/* SPDX-License-Identifier: MIT */
#ifndef CRISP_UNO_KIT_TIMER1_H
#define CRISP_UNO_KIT_TIMER1_H

/* Read TCNT1L first to latch TCNT1H. Uno kit startup sets 2 MHz. */
static unsigned short uno_kit_timer_ticks(void)
{
    unsigned short low = *(volatile unsigned char *)0x84;
    return (unsigned short)(low | (unsigned short)*(volatile unsigned char *)0x85 << 8);
}

#endif
