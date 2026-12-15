/* SPDX-License-Identifier: MIT */
#ifndef CRISP_UNO_KIT_PIR_H
#define CRISP_UNO_KIT_PIR_H

#include "crisp/pir.h"

/* Flat integer Uno R3/classic Nano interface. The standard native kit
 * startup supplies Timer 1 at 2 MHz. Use a free D2-D13 pin and a warm-up
 * in whole seconds (0..32767). Poll at least every 32 ms while warming
 * so the adapter can extend Timer 1's 16-bit counter. */
int clpirbegin(int pin, int warmup_seconds);
/* Return CRISP_PIR_ERROR if not started, or a CRISP_PIR_* event. */
int clpirpoll(void);
/* State from the most recent poll. See crisp_pir_ready and crisp_pir_level. */
int clpirready(void);
int clpirlevel(void);

#endif
