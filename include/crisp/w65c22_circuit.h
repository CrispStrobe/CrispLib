/* SPDX-License-Identifier: MIT */
#ifndef CRISP_W65C22_CIRCUIT_H
#define CRISP_W65C22_CIRCUIT_H

/* Initialize port B and Timer 1 on a 1 MHz W65C22 host. Port B is
 * exclusive to this provider. The program and its console may use port A.
 * Compile with CRISP_VIA_BASE=0x7ff0 for the ACK G-Pascal decode. */
int crisp_w65c22_circuit_init(void);

#endif
