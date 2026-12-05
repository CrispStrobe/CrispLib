/* SPDX-License-Identifier: MIT */
#ifndef CRISP_Q8_H
#define CRISP_Q8_H

/* ABI v1 declares the signed 16-bit scalar in search.h. */
#include <crisp/search.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Inputs and result are raw signed integers in units of 1/256.
 * Round to nearest (ties away from zero) and saturate to [-32768,32767]. */
cl_i16 cl_q8_mul_sat(cl_i16 a, cl_i16 b);

#ifdef __cplusplus
}
#endif
#endif
