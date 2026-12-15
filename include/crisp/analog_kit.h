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

/* Three measured ADC points for a photoresistor (lux) or exposed-trace
 * water probe (millimeters). Start with a zero-initialized curve. Values
 * must increase strictly in 0..32767. ADC codes may increase or decrease
 * strictly in 0..1023, and are listed in the same order as the values. */
struct crisp_analog_curve {
    int adc[3];
    int value[3];
};

/* Return zero on success. A rejected calibration leaves the old one intact. */
int crisp_analog_curve_set(struct crisp_analog_curve *curve,
                           int adc0, int value0, int adc1, int value1,
                           int adc2, int value2);

/* Interpolate to the nearest whole unit, clipping outside measured endpoints. */
int crisp_analog_curve_read(const struct crisp_analog_curve *curve, int raw);

/* Functions return CRISP_ANALOG_INVALID on invalid inputs or range errors. */
#endif
