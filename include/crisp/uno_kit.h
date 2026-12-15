/* SPDX-License-Identifier: MIT */
#ifndef CRISP_UNO_KIT_H
#define CRISP_UNO_KIT_H

/* One output mask for ULN2003 IN1..IN4, bit 0 first. The eight half-step
 * phases alternate one and two coils. Full step advances by two phases. */
int crisp_stepper_coils(unsigned int phase);

/* A is bit 0 and B is bit 1. Return a signed edge count; two-bit jumps
 * return 0 and require the caller to discard its partial detent. */
int crisp_quadrature_edge(unsigned int previous, unsigned int current);

/* HC-SR04 round-trip pulse width to millimeters at approximately 20 C.
 * Returns -1 for no pulse or values outside the nominal 20..4000 mm range. */
int crisp_hcsr04_mm(unsigned long pulse_us);

/* DHT11 five-byte frame in wire order. Temperatures and RH are tenths of a
 * degree Celsius and tenths of a percent. Returns -1 for invalid input or
 * -2 for a bad checksum. Outputs are assigned only on success. */
int crisp_dht11_decode(const unsigned char frame[5], int *temperature, int *humidity);

#endif
