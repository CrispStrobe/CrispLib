/* SPDX-License-Identifier: MIT */
#ifndef CRISP_W65C22_SPI_H
#define CRISP_W65C22_SPI_H

#include <crisp/spi_peripherals.h>

/* PB0 clock, PB1 data out, PB2/PB3 selects, PB4 data in.
 * Bind select 10 with MISO 127 or select 11 with MISO 12.
 * Use from foreground code. The optional VIA I²C service must
 * be initialized first and built with CRISP_VIA_SPI. */
int crisp_w65c22_spi_bind(struct crisp_spi_bus *, int select, int miso);

#endif
