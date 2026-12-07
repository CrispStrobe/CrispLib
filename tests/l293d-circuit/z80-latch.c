/* SPDX-License-Identifier: MIT */
#include <assert.h>
#include <stddef.h>
#include <crisp/circuit.h>
#include <crisp/gpio.h>
#include <crisp/l293d_circuit.h>

static int latch[16];
static size_t writes;

void crisp_latch_write(int levels)
{
    assert(writes < sizeof(latch) / sizeof(*latch));
    latch[writes++] = levels;
}

void crisp_z80_tick_ms(void) {}

int main(void)
{
    int motor;
    const int expected[] = {0, 0, 0, 2, 6, 2, 1, 5, 1, 0, 4, 0, 0};
    size_t i;

    assert(crisp_l293d_begin(2, 0, 1) == -1);
    assert(clcircuit(CL_CIRCUIT_L293D_BEGIN, 2, 1, 0, 1) == -1);
    assert(crisp_l293d_reverse(-1) == -1);
    assert(writes == 0);

    motor = clcircuit(CL_CIRCUIT_L293D_BEGIN, 2, 1, 0, 0);
    assert(motor >= 0);
    assert(crisp_l293d_forward(motor) == 0);
    assert(crisp_l293d_forward(motor + 1) == -1);
    assert(clcircuit(CL_CIRCUIT_L293D_COMMAND, motor, CRISP_MOTOR_BRAKE, 1, 0) == -1);
    assert(crisp_l293d_command(motor, CRISP_MOTOR_BRAKE + 1) == -1);
    assert(writes == 5);

    assert(clcircuit(CL_CIRCUIT_L293D_COMMAND, motor, CRISP_MOTOR_REVERSE, 0, 0) == 0);
    assert(crisp_l293d_brake(motor) == 0);
    assert(crisp_l293d_coast(motor) == 0);
    assert(writes == sizeof(expected) / sizeof(*expected));
    for (i = 0; i < writes; ++i)
        assert(latch[i] == expected[i]);
    return 0;
}
