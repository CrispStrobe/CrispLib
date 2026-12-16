/* SPDX-License-Identifier: MIT */
#ifndef CRISP_UNO_KIT_SPI_H
#define CRISP_UNO_KIT_SPI_H

#include "uno-kit-spi-transfer.h"
#include "uno-kit-timer1.h"

static void uno_kit_spi_begin(void)
{
    uno_kit_spi_setup(1);
}

#endif
