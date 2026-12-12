/* SPDX-License-Identifier: MIT */
#ifndef CRISP_Z80_LATCH_BOARD_H
#define CRISP_Z80_LATCH_BOARD_H

#define SCL 14
#define SDA 15

extern void crisp_z80_tick_ms(void);

static int wait_ms(void *context, int duration)
{
    (void)context;
    if (duration < 0 || duration > 32767)
        return -1;
    while (duration-- > 0) crisp_z80_tick_ms();
    return 0;
}

#endif
