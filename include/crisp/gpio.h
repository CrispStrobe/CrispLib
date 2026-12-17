/* SPDX-License-Identifier: MIT */
#ifndef CRISP_GPIO_H
#define CRISP_GPIO_H

/* Start at the stable logical level (0 or 1). On each equally spaced poll,
 * pass the previous result, the current 0/1 input and the same threshold
 * (1..255 samples). The result's low bit is the debounced level. A return
 * value of -1 indicates invalid input. Keep one state per input. */
/* Normalize an electrical input and take one caller-owned debounce step. */
int crisp_gpio_button_poll(int raw, int active_level, int samples, int state);
int crisp_gpio_debounce(int state, int level, int samples);

/* Return the high time in whole milliseconds, rounded to the nearest
 * millisecond with halves rounded up. Period is 1..32767 ms and duty is
 * an integer percentage (0..100). Invalid input returns -1. */
int crisp_gpio_pwm_on_ms(int period_ms, int duty_percent);

#define CRISP_MOTOR_COAST 0
#define CRISP_MOTOR_FORWARD 1
#define CRISP_MOTOR_REVERSE 2
#define CRISP_MOTOR_BRAKE 3

/* L293D-style input levels. Bits 2, 1, 0 are EN, IN1, IN2.
 * Disable EN before changing IN1/IN2, then apply the returned EN level.
 * A return value of -1 indicates an invalid command. */
int crisp_motor_levels(int command);

#endif
