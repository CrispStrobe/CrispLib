/* SPDX-License-Identifier: MIT */
#ifndef CRISP_RP2040_SPI_H
#define CRISP_RP2040_SPI_H

#include <crisp/spi_peripherals.h>

#define CRISP_RP2040_SPI_NO_MISO 127

struct crisp_rp2040_spi {
    int clock, mosi, select, miso;
};

/* Bind a mode 0 GPIO bus using the running RP2040 microsecond timer.
 * The caller owns these GPIOs and keeps the pin map alive while bound.
 * Previously selected devices need an idle-high select when changing maps. */
int crisp_rp2040_spi_bind(struct crisp_rp2040_spi *, struct crisp_spi_bus *,
    int clock, int mosi, int select, int miso);

#endif
