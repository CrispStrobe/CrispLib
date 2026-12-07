/* SPDX-License-Identifier: MIT */
#ifndef CRISP_RP2040_CIRCUIT_H
#define CRISP_RP2040_CIRCUIT_H

/* Start the compact Circuit provider without binding I²C. The Pico SDK
 * already starts its timer. The bare port supplies its own timer setup.
 * Returns 0 or the clock startup error. */
int crisp_rp2040_circuit_init(void);

#endif
