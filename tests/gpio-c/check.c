/* SPDX-License-Identifier: MIT */
#include <assert.h>
#include <limits.h>
#include <crisp/gpio.h>

int main(void)
{
    int threshold, stable, level, state, sample, duty;
    long period;

    /* For every threshold, prove the exact transition boundary in both
     * directions and that one matching sample discards pending bounce. */
    for (threshold = 1; threshold <= 255; ++threshold) {
        for (stable = 0; stable <= 1; ++stable) {
            level = 1 - stable;
            state = stable;
            for (sample = 1; sample < threshold; ++sample) {
                state = crisp_gpio_debounce(state, level, threshold);
                assert(state == sample * 2 + stable);
                assert(crisp_gpio_debounce(state, stable, threshold) == stable);
            }
            assert(crisp_gpio_debounce(state, level, threshold) == level);
            assert(crisp_gpio_debounce(level, level, threshold) == level);
        }
    }

    assert(crisp_gpio_debounce(-1, 0, 3) == -1);
    assert(crisp_gpio_debounce(6, 0, 3) == -1);
    assert(crisp_gpio_debounce(0, -1, 3) == -1);
    assert(crisp_gpio_debounce(0, 2, 3) == -1);
    assert(crisp_gpio_debounce(0, 0, 0) == -1);
    assert(crisp_gpio_debounce(INT_MAX, 0, 255) == -1);
    assert(crisp_gpio_debounce(0, 0, INT_MAX) == -1);

    /* Compare the narrow calculation with an independent wide product. */
    for (period = 1; period <= 32767; ++period) {
        for (duty = 0; duty <= 100; ++duty)
            assert(crisp_gpio_pwm_on_ms((int)period, duty) == (period * duty + 50) / 100);
    }
    assert(crisp_gpio_pwm_on_ms(0, 50) == -1);
    assert(crisp_gpio_pwm_on_ms(-1, 50) == -1);
#if INT_MAX > 32767
    assert(crisp_gpio_pwm_on_ms(INT_MAX, 50) == -1);
#endif
    assert(crisp_gpio_pwm_on_ms(20, -1) == -1);
    assert(crisp_gpio_pwm_on_ms(20, 101) == -1);

    assert(crisp_motor_levels(CRISP_MOTOR_COAST) == 0);
    assert(crisp_motor_levels(CRISP_MOTOR_FORWARD) == 6);
    assert(crisp_motor_levels(CRISP_MOTOR_REVERSE) == 5);
    assert(crisp_motor_levels(CRISP_MOTOR_BRAKE) == 4);
    assert(crisp_motor_levels(-1) == -1);
    assert(crisp_motor_levels(4) == -1);
    return 0;
}
