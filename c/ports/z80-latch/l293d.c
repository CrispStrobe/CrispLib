/* SPDX-License-Identifier: MIT */
#include <crisp/gpio.h>
#include <crisp/l293d_circuit.h>

#define ENABLE 2
#define INPUT1 1
#define INPUT2 0
#define MOTOR_HANDLE ((ENABLE * 32 + INPUT1) * 32 + INPUT2)

extern void crisp_latch_write(int levels);
extern void crisp_z80_tick_ms(void);

/* Own the entire output latch. Its Q2/Q1/Q0 drive EN1/IN1/IN2. */
int crisp_z80_motor(int command)
{
    static int levels;
    int next = crisp_motor_levels(command);
    if (next < 0)
        return next;
    crisp_latch_write(levels & 3);
    crisp_latch_write(next & 3);
    if (next & 4)
        crisp_latch_write(next);
    levels = next;
    return 0;
}

void crisp_z80_wait(int milliseconds)
{
    while (milliseconds > 0) {
        crisp_z80_tick_ms();
        --milliseconds;
    }
}

int crisp_l293d_begin(int enable, int input1, int input2)
{
    if (enable != ENABLE || input1 != INPUT1 || input2 != INPUT2)
        return -1;
    crisp_z80_motor(CRISP_MOTOR_COAST);
    return MOTOR_HANDLE;
}

int crisp_l293d_command(int motor, int command)
{
    if (motor != MOTOR_HANDLE)
        return -1;
    return crisp_z80_motor(command);
}

int crisp_l293d_forward(int motor) { return crisp_l293d_command(motor, CRISP_MOTOR_FORWARD); }
int crisp_l293d_reverse(int motor) { return crisp_l293d_command(motor, CRISP_MOTOR_REVERSE); }
int crisp_l293d_coast(int motor) { return crisp_l293d_command(motor, CRISP_MOTOR_COAST); }
int crisp_l293d_brake(int motor) { return crisp_l293d_command(motor, CRISP_MOTOR_BRAKE); }
