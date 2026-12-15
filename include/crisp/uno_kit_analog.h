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
/* Keep two independent three-point calibrations. Call AnalogRead to get
 * the raw code. Curves report estimated whole lux or millimeters. */
int cllightcalibrate(int adc0, int lux0, int adc1, int lux1, int adc2, int lux2);
int cllightlux(int raw);
int clwatercalibrate(int adc0, int mm0, int adc1, int mm1, int adc2, int mm2);
int clwaterdepth(int raw);
/* Set one pin D2..D13 as a digital input, optionally with internal pull-up.
 * Level is raw: 0 or 1, or -1 before initialization. */
int clanalogswitchbegin(int pin, int pullup);
int clanalogswitchlevel(void);

#endif
