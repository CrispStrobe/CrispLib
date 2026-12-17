/* SPDX-License-Identifier: MIT */
#include <limits.h>
#include <crisp/gpio.h>

int crisp_gpio_debounce(int state, int level, int samples)
{
    int stable;
    int count;
    if (samples < 1 || samples > 255 || state < 0 || state >= samples * 2 ||
        (level != 0 && level != 1))
        return -1;

    stable = state % 2;
    if (level == stable)
        return stable;

    count = state / 2 + 1;
    if (count == samples)
        return level;
    return count * 2 + stable;
}

int crisp_gpio_button_poll(int raw, int active_level, int samples, int state)
{
    if (raw < 0) return raw;
    if (raw > 1 || active_level < 0 || active_level > 1) return -1;
    return crisp_gpio_debounce(state, raw == active_level, samples);
}

int crisp_gpio_pwm_on_ms(int period_ms, int duty_percent)
{
    if (period_ms < 1 || duty_percent < 0 || duty_percent > 100)
        return -1;
#if INT_MAX > 32767
    if (period_ms > 32767)
        return -1;
#endif

    /* Split the product so it fits even when int is 16 bits. */
    return (period_ms / 100) * duty_percent +
        ((period_ms % 100) * duty_percent + 50) / 100;
}

int crisp_motor_levels(int command)
{
    switch (command) {
    case CRISP_MOTOR_COAST:   return 0;
    case CRISP_MOTOR_FORWARD: return 6;
    case CRISP_MOTOR_REVERSE: return 5;
    case CRISP_MOTOR_BRAKE:   return 4;
    default:                  return -1;
    }
}
