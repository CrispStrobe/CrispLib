/* SPDX-License-Identifier: MIT */
#include <crisp/circuit.h>
#include <crisp/gpio.h>
#include <crisp/l293d_circuit.h>

#define PIN_COUNT 32
#define MAX_MOTOR_HANDLE 32767

static int valid_pins(int enable, int input1, int input2)
{
    return enable >= 0 && enable < PIN_COUNT &&
        input1 >= 0 && input1 < PIN_COUNT && input2 >= 0 && input2 < PIN_COUNT &&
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
    if (motor < 0 || motor > MAX_MOTOR_HANDLE || command < CRISP_MOTOR_COAST || command > CRISP_MOTOR_BRAKE)
        return -1;
    enable = motor / PIN_COUNT / PIN_COUNT;
    input1 = motor / PIN_COUNT % PIN_COUNT;
    input2 = motor % PIN_COUNT;
    if (!valid_pins(enable, input1, input2))
        return -1;
    return clcircuit(CL_CIRCUIT_MOTOR, enable, input1, input2, command);
}

int crisp_l293d_forward(int motor) { return crisp_l293d_command(motor, CRISP_MOTOR_FORWARD); }
int crisp_l293d_reverse(int motor) { return crisp_l293d_command(motor, CRISP_MOTOR_REVERSE); }
int crisp_l293d_coast(int motor) { return crisp_l293d_command(motor, CRISP_MOTOR_COAST); }
int crisp_l293d_brake(int motor) { return crisp_l293d_command(motor, CRISP_MOTOR_BRAKE); }
