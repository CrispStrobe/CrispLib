/* SPDX-License-Identifier: MIT */
#include <crisp/circuit.h>
#include <crisp/l293d_circuit.h>

/* ACK EM BASIC CALL pushes references in reverse C argument order. */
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
