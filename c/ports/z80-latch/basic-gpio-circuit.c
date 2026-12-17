/* SPDX-License-Identifier: MIT */
#define CRISP_DIGITAL_BUTTON
#include <crisp/circuit_digital.h>
#include <crisp/circuit.h>
#include <crisp/gpio.h>
#ifdef CRISP_Z80_GPIO_MOTOR
#include <crisp/l293d_circuit.h>
#endif
#include "board.h"

#define BUTTON_PIN 13
#ifdef CRISP_Z80_GPIO_MOTOR
#define LED_PIN 11
#else
#define LED_PIN 8
#endif
#define BUTTON_MASK 8u

extern void crisp_latch_write(int levels);
extern unsigned crisp_latch_read(void);
#ifdef CRISP_Z80_SERVO
extern void crisp_z80_servo_frame(int width);
#endif

static int output_ready;
static int led_level;

#ifdef CRISP_Z80_GPIO_MOTOR
static int motor_levels;

void crisp_z80_shared_motor_write(int levels)
{
    motor_levels = levels;
    crisp_latch_write(motor_levels | led_level << 3);
}
#endif

static void drive_led(int level)
{
    led_level = level;
#ifdef CRISP_Z80_GPIO_MOTOR
    crisp_z80_shared_motor_write(motor_levels);
#else
    crisp_latch_write(level);
#endif
}

static int pulse_train(int duty, int period, int cycles)
{
    int high = crisp_gpio_pwm_on_ms(period, duty);
    if (!output_ready || high < 0 || cycles < 1 || cycles > 32767 / period)
        return -1;

    if (!high || high == period) {
        drive_led(high != 0);
        wait_ms(0, period * cycles);
        drive_led(0);
        return 0;
    }
    while (cycles-- > 0) {
        drive_led(1);
        wait_ms(0, high);
        drive_led(0);
        wait_ms(0, period - high);
    }
    return 0;
}

int clcircuit(int service, int a, int b, int c, int d)
{
    switch (service) {
    case CL_CIRCUIT_DIGITAL_VALUE:
        return crisp_circuit_digital(a, b, c, d);
    case CL_CIRCUIT_MODE:
        if (c || d) return -1;
        if (a == BUTTON_PIN && b == 0) return 0;
        if (a != LED_PIN || b != 1) return -1;
        drive_led(0);
        output_ready = 1;
        return 0;
    case CL_CIRCUIT_READ:
        if (b || c || d) return -1;
        if (a == BUTTON_PIN) return (crisp_latch_read() & BUTTON_MASK) != 0;
        return a == LED_PIN && output_ready ? led_level : -1;
    case CL_CIRCUIT_WRITE:
        if (a != LED_PIN || !output_ready || (b != 0 && b != 1) || c || d) return -1;
        drive_led(b);
        return 0;
    case CL_CIRCUIT_WAIT:
        return b || c || d ? -1 : wait_ms(0, a);
    case CL_CIRCUIT_BUTTON_POLL:
        return crisp_gpio_button_poll(a != BUTTON_PIN ? -1 : (crisp_latch_read() & BUTTON_MASK) != 0, b, c, d);
    case CL_CIRCUIT_DEBOUNCE:
        return d ? -1 : crisp_gpio_debounce(a, b, c);
#ifdef CRISP_Z80_GPIO_MOTOR
    case CL_CIRCUIT_L293D_BEGIN:
        return d ? -1 : crisp_l293d_begin(a, b, c);
    case CL_CIRCUIT_L293D_COMMAND:
        return c || d ? -1 : crisp_l293d_command(a, b);
#endif
    case CL_CIRCUIT_PWM:
        return a == LED_PIN ? pulse_train(b, c, d) : -1;
#ifdef CRISP_Z80_SERVO
    case CL_CIRCUIT_SERVO:
        if (a != LED_PIN || b < 1 || b > 2 || c < 1 || c > 1000 || d)
            return -1;
        drive_led(0);
        output_ready = 1;
        while (c-- > 0) crisp_z80_servo_frame(b);
        return 0;
#endif
    default:
        return -1;
    }
}
