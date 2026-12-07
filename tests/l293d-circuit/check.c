/* SPDX-License-Identifier: MIT */
#include <assert.h>
#include <string.h>
#include <crisp/circuit.h>
#include <crisp/gpio.h>
#include <crisp/l293d_circuit.h>

static int calls[5][5];
static int count, fail_on;

int clcircuit(int service, int a, int b, int c, int d)
{
    assert(count < 5);
    calls[count][0] = service;
    calls[count][1] = a;
    calls[count][2] = b;
    calls[count][3] = c;
    calls[count++][4] = d;
    return count == fail_on ? -7 : 0;
}

int main(void)
{
    static const int setup[5][5] = {
        {CL_CIRCUIT_MODE, 6, 1, 0, 0},
        {CL_CIRCUIT_WRITE, 6, 0, 0, 0},
        {CL_CIRCUIT_MODE, 4, 1, 0, 0},
        {CL_CIRCUIT_MODE, 5, 1, 0, 0},
        {CL_CIRCUIT_MOTOR, 6, 4, 5, CRISP_MOTOR_COAST}
    };
    int (*const actions[])(int) = {
        crisp_l293d_coast, crisp_l293d_forward, crisp_l293d_reverse, crisp_l293d_brake
    };
    int motor, command, failure;

    assert(crisp_l293d_begin(-1, 4, 5) < 0);
    assert(crisp_l293d_begin(6, 32, 5) < 0);
    assert(crisp_l293d_begin(6, 4, 6) < 0);
    assert(crisp_l293d_begin(6, 4, 4) < 0);
    assert(crisp_l293d_forward(-1) < 0);
    assert(crisp_l293d_forward(0) < 0);
    assert(count == 0);

    motor = crisp_l293d_begin(6, 4, 5);
    assert(motor >= 0);
    assert(count == 5 && memcmp(calls, setup, sizeof setup) == 0);
    for (command = CRISP_MOTOR_COAST; command <= CRISP_MOTOR_BRAKE; ++command) {
        count = 0;
        assert(actions[command](motor) == 0);
        assert(count == 1 && memcmp(calls[0], setup[4], 4 * sizeof(int)) == 0);
        assert(calls[0][4] == command);
    }

    count = 0;
    assert(crisp_l293d_command(motor, -1) < 0);
    assert(crisp_l293d_command(motor, CRISP_MOTOR_BRAKE + 1) < 0);
    assert(count == 0);

    for (failure = 1; failure <= 5; ++failure) {
        count = 0;
        fail_on = failure;
        assert(crisp_l293d_begin(6, 4, 5) == -7);
        assert(count == failure && memcmp(calls, setup, count * sizeof(calls[0])) == 0);
    }
    count = 0;
    fail_on = 1;
    assert(crisp_l293d_forward(motor) == -7);
    assert(count == 1);
    return 0;
}
