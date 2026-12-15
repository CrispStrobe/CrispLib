/* SPDX-License-Identifier: MIT */
#ifndef CRISP_ANALOG_KIT_H
#define CRISP_ANALOG_KIT_H

#define CRISP_ANALOG_INVALID (-32767 - 1)

/* Map a 10-bit ADC reading between two calibration points to 0..1000.
 * Either endpoint may be higher. Readings outside that range are clipped. */
int crisp_analog_scale(int raw, int zero, int full);

/* Map a calibrated axis to -1000..1000 with a dead zone in ADC counts on
 * either side of center. Outside the calibrated endpoints the result clips. */
int crisp_joystick_axis(int raw, int low, int center, int high, int dead_zone);

/* 10k/B3950 thermistor and a 10k series resistor, with a ratiometric
 * 10-bit ADC. Return tenths of a degree C, over -20 to 100 C. If the
 * thermistor goes to the supply, use high_side=1; if to ground, use 0. */
int crisp_ntc3950_temperature(int raw, int high_side);

/* All three return CRISP_ANALOG_INVALID on invalid inputs or range errors. */
#endif
