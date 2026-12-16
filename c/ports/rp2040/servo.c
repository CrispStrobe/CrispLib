/* SPDX-License-Identifier: MIT */
#include <crisp/rp2040_servo.h>
#include "gpio_mmio.h"

#define FRAME_US 20000UL
#define MAX_FRAMES (32767 / 20)

/* Drive both sides in the same frame so a differential-drive robot can
 * turn or drive straight. A single channel uses a zero second mask. */
static int pulse_train(int left_pin, int right_pin, int left_us, int right_us, int frames)
{
    unsigned long first, second, first_us, second_us, started;
    int frame;
    if (!rp2040_gpio_usable(left_pin) || left_us < 500 || left_us > 2500 ||
        frames < 1 || frames > MAX_FRAMES)
        return -1;
    if (right_pin != -1 && (!rp2040_gpio_usable(right_pin) || left_pin == right_pin ||
        right_us < 500 || right_us > 2500)) return -1;

    first = 1UL << left_pin;
    second = right_pin == -1 ? 0 : 1UL << right_pin;
    first_us = (unsigned long)left_us;
    second_us = (unsigned long)right_us;
    rp2040_gpio_init(left_pin, 1, 0);
    if (right_pin != -1) rp2040_gpio_init(right_pin, 1, 0);
    if (second && second_us < first_us) {
        first = 1UL << right_pin;
        second = 1UL << left_pin;
        first_us = (unsigned long)right_us;
        second_us = (unsigned long)left_us;
    }
    if (first_us == second_us) {
        first |= second;
        second = 0;
    }
    for (frame = 0; frame < frames; ++frame) {
        started = TIMER_LOW;
        GPIO_OUT_SET = first | second;
        while (TIMER_LOW - started < first_us) {}
        GPIO_OUT_CLR = first;
        if (second) {
            while (TIMER_LOW - started < second_us) {}
            GPIO_OUT_CLR = second;
        }
        while (TIMER_LOW - started < FRAME_US) {}
    }
    return 0;
}

int crisp_rp2040_servo_pulses(int pin, int high_ms, int frames)
{
    if (high_ms != 1 && high_ms != 2) return -1;
    return crisp_rp2040_servo_pulse_us(pin, high_ms * 1000, frames);
}

int crisp_rp2040_servo_pulse_us(int pin, int high_us, int frames)
{
    return pulse_train(pin, -1, high_us, 0, frames);
}

int crisp_rp2040_servo_pair_us(int left_pin, int right_pin, int left_us, int right_us, int frames)
{
    if (right_pin < 0) return -1;
    return pulse_train(left_pin, right_pin, left_us, right_us, frames);
}
