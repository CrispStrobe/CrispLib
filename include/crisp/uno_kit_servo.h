/* SPDX-License-Identifier: MIT */
#ifndef CRISP_UNO_KIT_SERVO_H
#define CRISP_UNO_KIT_SERVO_H

/* One continuous SG90 output on D9 or D10 of a 16 MHz Uno R3/classic Nano.
 * This native provider owns Timer 1 while attached. Don't use Timer 1
 * PWM, bus/timing APIs or clkitwait concurrently. Use clsg90wait instead. */
enum crisp_sg90_status {
    CRISP_SG90_OK = 0,
    CRISP_SG90_INVALID = -1,
    CRISP_SG90_TIMER = -2,
    CRISP_SG90_TIMEOUT = -3
};

/* Start at the center of the current calibration (initially 1000..2000 us).
 * Attaching the same pin updates calibration without restarting the pulses. */
int clsg90begin(int pin);
int clsg90attach(int pin, int minimum_us, int maximum_us);
/* Set calibration within 544..2400 us. Clamp the current command if needed. */
int clsg90endpoints(int minimum_us, int maximum_us);
/* Write degrees 0..180 or a command inside the calibrated pulse range. */
int clsg90angle(int degrees);
int clsg90pulse(int microseconds);
int clsg90read(void);     /* Last programmed width, or -1 while detached. */
int clsg90attached(void); /* 1 while attached, 0 otherwise. */
int clsg90detach(void);   /* Stop pulses, drive LOW and restore the old Timer 1 mode. */
/* Wait 0..32767 ms while PWM continues. Works while attached or when the
 * detached board's Timer 1 is running at 2 MHz in normal mode. */
int clsg90wait(int milliseconds);

#endif
