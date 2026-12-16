/* SPDX-License-Identifier: MIT */
#ifndef CRISP_RP2040_SERVO_H
#define CRISP_RP2040_SERVO_H

/* Synchronous 20 ms frames, a 1 or 2 ms high pulse, then drive low.
 * The caller owns the pin and starts the RP2040 microsecond timer. */
int crisp_rp2040_servo_pulses(int pin, int high_ms, int frames);
int crisp_rp2040_servo_pulse_us(int pin, int high_us, int frames);
int crisp_rp2040_servo_pair_us(int left_pin, int right_pin, int left_us, int right_us, int frames);

#endif
