/* SPDX-License-Identifier: MIT */
#ifndef CRISP_TECHNIC_H
#define CRISP_TECHNIC_H

/* Five axes at most. A UART frame is TD + four or five values + LF.
 * Returns the number of bytes, or zero without changing out on error. */
#define CRISP_TECHNIC_FRAME_CAPACITY 8
int crisp_technic_frame(char *out, int capacity, const int *axes, int count);

/* A caller supplies its GPIO port. The pin table is indexed by axis:
 * positive, negative. Initialise both pins low before the first call.
 * The inactive output is released before the other output is asserted. */
typedef int (*crisp_technic_write)(void *context, int pin, int level);
int crisp_technic_contact(crisp_technic_write write, void *context, int positive,
                          int negative, int command);

#endif
