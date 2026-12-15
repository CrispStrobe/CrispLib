/* SPDX-License-Identifier: MIT */
#ifndef CRISP_UNO_KIT_SENSING_H
#define CRISP_UNO_KIT_SENSING_H

/* Flat integer API for the native Uno R3 and classic Nano. The board
 * startup configures Timer 1 at 2 MHz. Both devices use D2-D13 and own
 * their selected pins. Initialize each before use. */
#define CRISP_SENSING_CONFIG (-1)
#define CRISP_SENSING_TIMEOUT (-2)
#define CRISP_SENSING_RANGE (-3)
#define CRISP_SENSING_CHECKSUM (-4)
#define CRISP_SENSING_NO_TEMPERATURE (-32767 - 1)

/* The DHT11 data line needs an external pull-up. Wait at least 2 s after
 * power-up and between read attempts. Reads block for the start pulse
 * and response. They return 0 on success or a named negative status.
 * An unsuccessful read invalidates both cached values. */
int cldht11begin(int pin);
int cldht11read(void);
/* Signed tenths of a degree Celsius; NO_TEMPERATURE if unavailable. */
int cldht11temperature(void);
/* Tenths of a percent RH, or CONFIG if no valid sample is cached. */
int cldht11humidity(void);

/* Connect TRIG and ECHO to separate pins. Allow at least 60 ms from one
 * trigger to the next. Returns millimeters or a named negative status.
 * A missing/stuck echo times out; a short/long echo outside 20..4000 mm
 * reports RANGE. Each call waits at most 28 ms for each echo edge. */
int clhcsr04begin(int trigger, int echo);
int clhcsr04millimeters(void);

#endif
