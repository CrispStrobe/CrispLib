/* SPDX-License-Identifier: MIT */
#include <crisp/gpio.h>

extern void crisp_latch_write(int levels);
extern void crisp_z80_tick_ms(void);

/* Own the entire output latch. Its Q2/Q1/Q0 drive EN1/IN1/IN2. */
int crisp_z80_motor(int command)
{
    static int levels;
    int next = crisp_motor_levels(command);
    if (next < 0)
        return next;
    crisp_latch_write(levels & 3);
    crisp_latch_write(next & 3);
    if (next & 4)
        crisp_latch_write(next);
    levels = next;
    return 0;
}

void crisp_z80_wait(int milliseconds)
{
    while (milliseconds > 0) {
        crisp_z80_tick_ms();
        --milliseconds;
    }
}
