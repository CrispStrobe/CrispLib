/* SPDX-License-Identifier: MIT */
#ifndef CRISPLIB_BASIC_CIRCUIT_ARGUMENTS_H
#define CRISPLIB_BASIC_CIRCUIT_ARGUMENTS_H

#include <crisp/circuit.h>

static int cl_basic_circuit(long service, long a, long b, long c, long d)
{
    if (service < -32767L - 1 || service > 32767L ||
        a < -32767L - 1 || a > 32767L ||
        b < -32767L - 1 || b > 32767L ||
        c < -32767L - 1 || c > 32767L ||
        d < -32767L - 1 || d > 32767L)
        return -1;
    return clcircuit((int)service, (int)a, (int)b, (int)c, (int)d);
}

#endif
