/* SPDX-License-Identifier: MIT */
#ifndef CRISP_UNO_KIT_ANALOG_H
#define CRISP_UNO_KIT_ANALOG_H

#include <crisp/analog_kit.h>

/* Native Uno ADC0 to ADC5. AVcc reference. Error is -1 for bad setup or
 * channel, -2 for a stalled conversion. Successful reads are 0..1023. */
int clanalogbegin(void);
int clanalogread(int channel);
int clanalogscale(int raw, int zero, int full);
int clanalogaxis(int raw, int low, int center, int high, int dead_zone);
int clanalogtemperature(int raw, int high_side);
/* Set one pin D2..D13 as a digital input, optionally with internal pull-up.
 * Level is raw: 0 or 1, or -1 before initialization. */
int clanalogswitchbegin(int pin, int pullup);
int clanalogswitchlevel(void);

#endif
