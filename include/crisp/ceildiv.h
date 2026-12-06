/* SPDX-License-Identifier: MIT */
#ifndef CRISP_CEILDIV_H
#define CRISP_CEILDIV_H

/* Blocks of denominator units needed for numerator units.
 * numerator: 0..32767, denominator: 1..32767. Returns -1 outside these bounds. */
int cl_ceildiv(int numerator, int denominator);

#endif
