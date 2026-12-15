/* SPDX-License-Identifier: MIT */
#ifndef CRISP_UNO_KIT_SOUND_H
#define CRISP_UNO_KIT_SOUND_H

#include "crisp/sound.h"

/* Flat integer Uno R3/classic Nano interface. AO channel is 0..5 and DO
 * connects to D2..D13. Use -1 to omit either route and wire at least one.
 * Pass active_high=1 if the board's comparator goes high on detection. */
int clsoundbegin(int analog_channel, int digital_pin, int active_high);
/* Configure 2..256 samples per window and two 10-bit ADC thresholds. */
int clsoundwindow(int samples, int trigger, int release);
/* Read one AO conversion without touching the window. 0..1023, -1 if AO
 * is unavailable, or -2 if a conversion times out. */
int clsoundraw(void);
/* Feed one reading to the window. CRISP_SOUND_* status, or -2 ADC timeout. */
int clsoundpoll(void);
/* Last completed peak-to-peak ADC count, or -1 if unavailable. */
int clsoundpeak(void);
/* Software AO alarm, separate from the digital comparator. */
int clsoundactive(void);
/* Normalize DO using the selected polarity, or -1 if DO is unavailable. */
int clsoundcomparator(void);

#endif
