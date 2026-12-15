/* SPDX-License-Identifier: MIT */
#ifndef CRISP_UNO_KIT_SPI_H
#define CRISP_UNO_KIT_SPI_H

#include "uno-kit-spi-transfer.h"
#include "uno-kit-timer1.h"

static void uno_kit_spi_delay_us(void *context, unsigned int us)
{
    unsigned short start, slice;
    (void)context;
    while (us) {
        slice = us > 10000u ? 10000u : (unsigned short)us;
        start = uno_kit_timer_ticks();
        while ((unsigned short)(uno_kit_timer_ticks() - start) < 2u * slice) {}
        us -= slice;
    }
}

static void uno_kit_spi_begin(void)
{
    uno_kit_spi_setup(1);
}

#endif
