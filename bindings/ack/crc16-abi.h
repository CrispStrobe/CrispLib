/* Generated from abi/bindings/ack-v1.json. SPDX-License-Identifier: MIT */
#include <crisp/types.h>
void clcrcstep(int *hi, int *lo, int octet, int *status);
void clcrcblock(int *hi, int *lo, const cl_u8 *bytes, int length, int *status);
