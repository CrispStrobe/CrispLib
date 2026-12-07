/* SPDX-License-Identifier: MIT */
#include <crisp/circuit.h>
#include <crisp/rp2040_i2c.h>

/* ACK EM BASIC CALL pushes references in reverse C argument order. */
void clbi2cinit(int *result, const int *sda, const int *scl)
{
    *result = crisp_rp2040_i2c_circuit_init(*scl, *sda);
}

void clbcircuit(int *result, const int *d, const int *c, const int *b,
    const int *a, const int *service)
{
    *result = clcircuit(*service, *a, *b, *c, *d);
}
