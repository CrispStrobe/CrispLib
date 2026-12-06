/* SPDX-License-Identifier: MIT */
#ifndef CRISP_PCF8574_H
#define CRISP_PCF8574_H

struct crisp_i2c_byte_bus {
    void *context;
    int (*write_byte)(void *context, int address, int octet);
    int (*read_byte)(void *context, int address);
};

/* Return the 7-bit address for A2:A0 (0..7) and chip variant
 * (0 = PCF8574, 1 = PCF8574A). Invalid arguments return -1. */
int crisp_pcf8574_address(int straps, int variant);

/* Write the entire port latch. A bit written as one releases its pin for
 * input. Write returns zero on success. Read returns the actual pin octet.
 * Invalid arguments return -1; bus errors propagate from the transport. */
int crisp_pcf8574_write(const struct crisp_i2c_byte_bus *bus, int address, int octet);
int crisp_pcf8574_read(const struct crisp_i2c_byte_bus *bus, int address);

#endif
