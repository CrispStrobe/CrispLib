/* SPDX-License-Identifier: MIT */
#include <crisp/circuit.h>
#include <crisp/rp2040_i2c.h>
#include <crisp/rp2040_circuit.h>

/* ACK EM BASIC CALL pushes references in reverse C argument order. */
void clbrpinit(int *result)
{
    *result = crisp_rp2040_circuit_init();
}

void clbi2cinit(int *result, const int *sda, const int *scl)
{
    *result = crisp_rp2040_i2c_circuit_init(*scl, *sda);
}

void clbcircuit(int *result, const int *d, const int *c, const int *b,
    const int *a, const int *service)
{
    *result = clcircuit(*service, *a, *b, *c, *d);
}

#ifdef CRISP_RP2040_L293D
#include <crisp/l293d_circuit.h>

void clbl293dbegin(int *motor, const int *input2, const int *input1, const int *enable)
{
    *motor = crisp_l293d_begin(*enable, *input1, *input2);
}
void clbl293dforward(int *status, const int *motor) { *status = crisp_l293d_forward(*motor); }
void clbl293dreverse(int *status, const int *motor) { *status = crisp_l293d_reverse(*motor); }
void clbl293dcoast(int *status, const int *motor) { *status = crisp_l293d_coast(*motor); }
void clbl293dbrake(int *status, const int *motor) { *status = crisp_l293d_brake(*motor); }
void clbl293dwait(int *status, const int *milliseconds)
{
    *status = clcircuit(CL_CIRCUIT_WAIT, *milliseconds, 0, 0, 0);
}
#endif
