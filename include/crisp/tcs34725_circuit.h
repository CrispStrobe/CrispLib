/* SPDX-License-Identifier: MIT */
#ifndef CRISP_TCS34725_CIRCUIT_H
#define CRISP_TCS34725_CIRCUIT_H

/* Use the active Circuit provider and a bus ID of SCL * 128 + SDA.
 * begin configures address 0x29 and returns 0 or a negative status.
 * read_clear acquires a sample and returns 0–65535 counts or a negative status. */
int crisp_tcs34725_circuit_begin(int packed_pins);
long crisp_tcs34725_circuit_read_clear(int packed_pins);

#endif
