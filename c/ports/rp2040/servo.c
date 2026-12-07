/* SPDX-License-Identifier: MIT */
#include <crisp/circuit_devices.h>
#include <crisp/rp2040_servo.h>
#include "gpio_mmio.h"

#define FRAME_US 20000UL
#define MAX_FRAMES (32767 / 20)

int crisp_rp2040_servo_pulses(int pin, int high_ms, int frames)
{
    unsigned long mask, high_us, started;
    int frame;
    if (!rp2040_gpio_usable(pin) || crisp_servo_duty(high_ms) < 0 ||
        frames < 1 || frames > MAX_FRAMES)
        return -1;

    mask = 1UL << pin;
    high_us = 1000UL * (unsigned long)high_ms;
    rp2040_gpio_init(pin, 1, 0);
    for (frame = 0; frame < frames; ++frame) {
        started = TIMER_LOW;
        GPIO_OUT_SET = mask;
        while (TIMER_LOW - started < high_us) {}
        GPIO_OUT_CLR = mask;
        while (TIMER_LOW - started < FRAME_US) {}
    }
    return 0;
}
