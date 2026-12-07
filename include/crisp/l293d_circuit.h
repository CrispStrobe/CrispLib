/* SPDX-License-Identifier: MIT */
#ifndef CRISP_L293D_CIRCUIT_H
#define CRISP_L293D_CIRCUIT_H

/* Configure three distinct GPIO IDs (0..31). Begin leaves the bridge
 * coasting and returns a nonnegative motor handle or a negative status.
 * The portable implementation requires Circuit mode, write and motor
 * operations. A fixed-latch port may restrict the accepted pin tuple. */
int crisp_l293d_begin(int enable, int input1, int input2);

/* Commands return 0 or the provider's error. Use the handle from a
 * successful begin. Forward and reverse use the full enabled output. */
int crisp_l293d_forward(int motor);
int crisp_l293d_reverse(int motor);
int crisp_l293d_coast(int motor);
int crisp_l293d_brake(int motor);
int crisp_l293d_command(int motor, int command);

#endif
