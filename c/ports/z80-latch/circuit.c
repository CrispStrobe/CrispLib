/* SPDX-License-Identifier: MIT */
#include <crisp/circuit.h>
#include <crisp/l293d_circuit.h>

extern int crisp_z80_motor(int command);
extern void crisp_z80_wait(int milliseconds);

/* The fixed latch maps Q2/Q1/Q0 to EN1/IN1/IN2. */
int clcircuit(int service, int a, int b, int c, int d)
{
    if (service == CL_CIRCUIT_L293D_BEGIN && !d)
        return crisp_l293d_begin(a, b, c);
    if (service == CL_CIRCUIT_L293D_COMMAND && !c && !d)
        return crisp_l293d_command(a, b);
    if (service == CL_CIRCUIT_MOTOR && a == 2 && b == 1 && c == 0)
        return crisp_z80_motor(d);
    if (service == CL_CIRCUIT_WAIT && a >= 0 && !b && !c && !d) {
        crisp_z80_wait(a);
        return 0;
    }
    return -1;
}

/* ACK EM BASIC CALL pushes arguments in reverse order. */
void clbcircuit(int *result, const int *d, const int *c, const int *b,
    const int *a, const int *service)
{
    *result = clcircuit(*service, *a, *b, *c, *d);
}
