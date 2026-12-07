/* SPDX-License-Identifier: MIT */
/* RP2040 datasheet: RESETS, XOSC, CLOCKS, WATCHDOG, TIMER and SIO. */
#include <crisp/gpio.h>

#define MMIO(address) (*(volatile unsigned long *)(address))
#define GPIO_OUT_SET MMIO(0xd0000014UL)
#define GPIO_OUT_CLR MMIO(0xd0000018UL)
#define GPIO_OE_SET MMIO(0xd0000024UL)
#define GPIO_OE_CLR MMIO(0xd0000028UL)
#define GPIO_CTRL(pin) MMIO(0x40014004UL + 8UL * (pin))
#define MOTOR_ENABLE (1UL << 9)
#define MOTOR_FIRST (1UL << 4)
#define MOTOR_SECOND (1UL << 5)
#define MOTOR_DONE (1UL << 13)
#define MOTOR_OUTPUTS (MOTOR_ENABLE | MOTOR_FIRST | MOTOR_SECOND | MOTOR_DONE)

static int wait_for(volatile unsigned long *reg, unsigned long mask)
{
    unsigned long attempts = 100000UL;
    while (attempts--) {
        if ((*reg & mask) == mask)
            return 0;
    }
    return -1;
}

int crisp_pico_init(void)
{
    /* IO_BANK0, PADS_BANK0, TIMER. Leave unrelated resets untouched. */
    const unsigned long resets = (1UL << 5) | (1UL << 8) | (1UL << 21);
    MMIO(0x4000f000UL) = resets;
    if (wait_for(&MMIO(0x4000c008UL), resets))
        return -1;
    GPIO_OE_CLR = MOTOR_OUTPUTS;
    GPIO_OUT_CLR = MOTOR_OUTPUTS;
    GPIO_CTRL(9) = 5;
    GPIO_CTRL(4) = 5;
    GPIO_CTRL(5) = 5;
    GPIO_CTRL(13) = 5;
    GPIO_OE_SET = MOTOR_OUTPUTS;

    /* Pico's 12 MHz crystal supplies clk_ref. The watchdog divides by 12
     * for the timer's microsecond timebase. clk_sys is platform-owned. */
    MMIO(0x4002400cUL) = 47;
    MMIO(0x40024000UL) = 0x00fabaa0UL;
    if (wait_for(&MMIO(0x40024004UL), 1UL << 31))
        return -1;
    MMIO(0x40008030UL) = 2;
    if (wait_for(&MMIO(0x40008038UL), 1UL << 2))
        return -1;
    MMIO(0x4005802cUL) = (1UL << 9) | 12UL;
    return 0;
}

int crisp_pico_motor(int command)
{
    int levels = crisp_motor_levels(command);
    unsigned long high = 0;
    if (levels < 0)
        return levels;
    GPIO_OUT_CLR = MOTOR_ENABLE;
    GPIO_OUT_CLR = MOTOR_FIRST | MOTOR_SECOND;
    if (levels & 2) high |= MOTOR_FIRST;
    if (levels & 1) high |= MOTOR_SECOND;
    GPIO_OUT_SET = high;
    if (levels & 4)
        GPIO_OUT_SET = MOTOR_ENABLE;
    return 0;
}

void crisp_pico_wait(int milliseconds)
{
    unsigned long started, delay;
    if (milliseconds <= 0 || milliseconds > 32767)
        return;
    started = MMIO(0x40054028UL);
    delay = (unsigned long)milliseconds * 1000UL;
    while (MMIO(0x40054028UL) - started < delay) {}
}

void crisp_pico_done(void)
{
    GPIO_OUT_SET = MOTOR_DONE;
}
