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

#define CRISP_MAX7219_CHAIN_MAX_DEVICES 8
#define CRISP_MAX7219_CHAIN_ALL (-1)

/* A device index of 0 selects the chip wired directly to the host DIN.
 * Use CHAIN_ALL to write to every chip. Each call holds select low for a
 * complete farthest-first frame, with NO-OP words for unselected chips.
 * Initialization clears and enables every chip. Returns 0 on success,
 * -1 for invalid arguments, or the first transport error. */
int crisp_max7219_chain_init(const struct crisp_spi_bus *, int devices, int intensity);
int crisp_max7219_chain_write(const struct crisp_spi_bus *, int devices, int device, int reg, int value);

/* Single-ended channels 0..7, or the differential configuration from the
 * MCP3008 channel table when single_ended is zero. Returns 0..1023. */
int crisp_mcp3008_read(const struct crisp_spi_bus *, int channel, int single_ended);

#endif
