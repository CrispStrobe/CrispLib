/* SPDX-License-Identifier: MIT */
#include <limits.h>
#include <crisp/circuit.h>
#include <crisp/gpio.h>
#include <crisp/l293d_circuit.h>

#define PIN_COUNT 32
#define MAX_MOTOR_HANDLE 32767
#ifndef CRISP_L293D_PIN_FIRST
#define CRISP_L293D_PIN_FIRST 0
#endif
#ifndef CRISP_L293D_PIN_LAST
#define CRISP_L293D_PIN_LAST (PIN_COUNT - 1)
#endif
#if CRISP_L293D_PIN_FIRST < 0 || CRISP_L293D_PIN_LAST >= PIN_COUNT || CRISP_L293D_PIN_FIRST > CRISP_L293D_PIN_LAST
#error L293D pin limits must lie within the motor handle range
#endif

static int valid_pin(int pin)
{
    return pin >= CRISP_L293D_PIN_FIRST && pin <= CRISP_L293D_PIN_LAST;
}

static int valid_pins(int enable, int input1, int input2)
{
    return valid_pin(enable) && valid_pin(input1) && valid_pin(input2) &&
        enable != input1 && enable != input2 && input1 != input2;
}

int crisp_l293d_begin(int enable, int input1, int input2)
{
    int status;
    if (!valid_pins(enable, input1, input2))
        return -1;
    status = clcircuit(CL_CIRCUIT_MODE, enable, 1, 0, 0);
    if (!status)
        status = clcircuit(CL_CIRCUIT_WRITE, enable, 0, 0, 0);
    if (!status)
        status = clcircuit(CL_CIRCUIT_MODE, input1, 1, 0, 0);
    if (!status)
        status = clcircuit(CL_CIRCUIT_MODE, input2, 1, 0, 0);
    if (!status)
        status = clcircuit(CL_CIRCUIT_MOTOR, enable, input1, input2, CRISP_MOTOR_COAST);
    return status ? status : (enable * PIN_COUNT + input1) * PIN_COUNT + input2;
}

int crisp_l293d_command(int motor, int command)
{
    int enable, input1, input2;
    if (motor < 0 || command < CRISP_MOTOR_COAST || command > CRISP_MOTOR_BRAKE)
        return -1;
#if INT_MAX > MAX_MOTOR_HANDLE
    if (motor > MAX_MOTOR_HANDLE)
        return -1;
#endif
    enable = motor / PIN_COUNT / PIN_COUNT;
    input1 = motor / PIN_COUNT % PIN_COUNT;
    input2 = motor % PIN_COUNT;
    if (!valid_pins(enable, input1, input2))
        return -1;
    return clcircuit(CL_CIRCUIT_MOTOR, enable, input1, input2, command);
}

#ifndef CRISP_L293D_COMMAND_ONLY
int crisp_l293d_forward(int motor) { return crisp_l293d_command(motor, CRISP_MOTOR_FORWARD); }
int crisp_l293d_reverse(int motor) { return crisp_l293d_command(motor, CRISP_MOTOR_REVERSE); }
int crisp_l293d_coast(int motor) { return crisp_l293d_command(motor, CRISP_MOTOR_COAST); }
int crisp_l293d_brake(int motor) { return crisp_l293d_command(motor, CRISP_MOTOR_BRAKE); }
#endif
