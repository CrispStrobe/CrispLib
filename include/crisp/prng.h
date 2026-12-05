/* SPDX-License-Identifier: MIT */
#ifndef CRISP_PRNG_H
#define CRISP_PRNG_H

/* Advance one caller-owned state in [1, 30268]. Invalid states return 0. */
int cl_prng_next(int state);

#endif
