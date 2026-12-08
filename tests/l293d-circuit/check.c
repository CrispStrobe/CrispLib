/* SPDX-License-Identifier: MIT */
#include <assert.h>
#include <string.h>
#include <crisp/circuit.h>
#include <crisp/gpio.h>
#include <crisp/l293d_circuit.h>

static int calls[5][5];
static int count, fail_on;

#ifdef CRISP_L293D_PIN_FIRST
enum { ENABLE_PIN = CRISP_L293D_PIN_FIRST + 2, INPUT1_PIN = CRISP_L293D_PIN_FIRST + 1,
    INPUT2_PIN = CRISP_L293D_PIN_FIRST };
#else
enum { ENABLE_PIN = 6, INPUT1_PIN = 4, INPUT2_PIN = 5 };
#endif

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
        {CL_CIRCUIT_MODE, ENABLE_PIN, 1, 0, 0},
        {CL_CIRCUIT_WRITE, ENABLE_PIN, 0, 0, 0},
        {CL_CIRCUIT_MODE, INPUT1_PIN, 1, 0, 0},
        {CL_CIRCUIT_MODE, INPUT2_PIN, 1, 0, 0},
        {CL_CIRCUIT_MOTOR, ENABLE_PIN, INPUT1_PIN, INPUT2_PIN, CRISP_MOTOR_COAST}
    };
    int (*const actions[])(int) = {
        crisp_l293d_coast, crisp_l293d_forward, crisp_l293d_reverse, crisp_l293d_brake
    };
    int motor, command, failure;

    assert(crisp_l293d_begin(-1, INPUT1_PIN, INPUT2_PIN) < 0);
    assert(crisp_l293d_begin(ENABLE_PIN, 32, INPUT2_PIN) < 0);
    assert(crisp_l293d_begin(ENABLE_PIN, INPUT1_PIN, ENABLE_PIN) < 0);
    assert(crisp_l293d_begin(ENABLE_PIN, INPUT1_PIN, INPUT1_PIN) < 0);
#ifdef CRISP_L293D_PIN_FIRST
    assert(crisp_l293d_begin(ENABLE_PIN, INPUT1_PIN, CRISP_L293D_PIN_FIRST - 1) < 0);
    assert(crisp_l293d_begin(ENABLE_PIN, CRISP_L293D_PIN_LAST + 1, INPUT2_PIN) < 0);
#endif
    assert(crisp_l293d_forward(-1) < 0);
    assert(crisp_l293d_forward(0) < 0);
    assert(count == 0);

    motor = crisp_l293d_begin(ENABLE_PIN, INPUT1_PIN, INPUT2_PIN);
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
        assert(crisp_l293d_begin(ENABLE_PIN, INPUT1_PIN, INPUT2_PIN) == -7);
        assert(count == failure && memcmp(calls, setup, count * sizeof(calls[0])) == 0);
    }
    count = 0;
    fail_on = 1;
    assert(crisp_l293d_forward(motor) == -7);
    assert(count == 1);
    return 0;
}
