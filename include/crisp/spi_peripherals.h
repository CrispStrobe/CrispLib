/* SPDX-License-Identifier: MIT */
#ifndef CRISP_SPI_PERIPHERALS_H
#define CRISP_SPI_PERIPHERALS_H

/* Mode 0, MSB first, one active-low select pulse for the entire frame.
 * A null input pointer permits a transmit-only bus. */
struct crisp_spi_bus {
    void *context;
    int (*transfer)(void *, const unsigned char *, unsigned char *, int);
};

int crisp_max7219_init(const struct crisp_spi_bus *, int intensity);
int crisp_max7219_write(const struct crisp_spi_bus *, int reg, int value);
int crisp_max7219_fill(const struct crisp_spi_bus *, int row_mask);
int crisp_max7219_pair_init(const struct crisp_spi_bus *, int near_intensity, int far_intensity);
int crisp_max7219_pair_write(const struct crisp_spi_bus *, int reg, int near_value, int far_value);
/* Single-ended channels 0..7, or the differential configuration from the
 * MCP3008 channel table when single_ended is zero. Returns 0..1023. */
int crisp_mcp3008_read(const struct crisp_spi_bus *, int channel, int single_ended);

#endif
