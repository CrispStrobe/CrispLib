/* SPDX-License-Identifier: MIT */
#include <crisp/circuit.h>
#ifdef CRISP_W65C22_I2C
#include <crisp/w65c22_i2c.h>

void clbviai2cinit(int *result)
{
    *result = crisp_w65c22_i2c_circuit_init();
}
#else
#include <crisp/w65c22_circuit.h>

void clbviainit(int *result)
{
    *result = crisp_w65c22_circuit_init();
}

#endif

/* ACK EM BASIC pushes CALL references in reverse order. */
void clbcircuit(int *result, const int *d, const int *c, const int *b,
    const int *a, const int *operation)
{
    *result = clcircuit(*operation, *a, *b, *c, *d);
}
