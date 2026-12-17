/* SPDX-License-Identifier: MIT */
#define CRISP_DIGITAL_BITS
#define CRISP_DIGITAL_BUTTON
#define CRISP_DIGITAL_KEYS
#include <crisp/circuit_digital.h>
#include <crisp/circuit.h>
#include <crisp/gpio.h>
#include "circuit_backend.h"
#include "gpio_mmio.h"

static int available(int pin)
{
    /* UART0 uses GP0/GP1 in the firmware examples. */
    return pin >= 2 && rp2040_gpio_usable(pin);
}

static int is_output(int pin)
{
    return available(pin) && GPIO_CTRL(pin) == GPIO_FUNC_SIO &&
        (GPIO_OE & (1UL << pin));
}

static int set_mode(int pin, int mode)
{
    if (!available(pin) || mode < 0 || mode > 2)
        return -1;
    rp2040_gpio_init(pin, mode == 1, 0);
    if (mode == 2)
        PADS_GPIO(pin) |= PADS_PULL_UP;
    return 0;
}

static int write_pin(int pin, int level)
{
    if (!is_output(pin) || (level != 0 && level != 1))
        return -1;
    if (level)
        GPIO_OUT_SET = 1UL << pin;
    else
        GPIO_OUT_CLR = 1UL << pin;
    return 0;
}

static void wait_from(unsigned long start, unsigned long interval)
{
    while (TIMER_LOW - start < interval) {}
}

static int pulse_train(int pin, int duty, int period, int cycles)
{
    int high = crisp_gpio_pwm_on_ms(period, duty);
    unsigned long mask, frame_us, high_us, started;
    int i;
    if (high < 0 || cycles < 1 || cycles > 32767 / period || !is_output(pin))
        return -1;
    mask = 1UL << pin;
    frame_us = (unsigned long)period * 1000UL;
    if (high == 0 || high == period) {
        write_pin(pin, high != 0);
        wait_from(TIMER_LOW, frame_us * (unsigned long)cycles);
    } else {
        high_us = (unsigned long)high * 1000UL;
        for (i = 0; i < cycles; ++i) {
            started = TIMER_LOW;
            GPIO_OUT_SET = mask;
            wait_from(started, high_us);
            GPIO_OUT_CLR = mask;
            wait_from(started, frame_us);
        }
    }
    GPIO_OUT_CLR = mask;
    return 0;
}

static int motor(int enable, int first, int second, int command)
{
    int levels = crisp_motor_levels(command);
    unsigned long enabled, inputs_high = 0;
    if (levels < 0 || enable == first || enable == second || first == second ||
        !is_output(enable) || !is_output(first) || !is_output(second))
        return -1;
    enabled = 1UL << enable;
    if (levels & 2)
        inputs_high |= 1UL << first;
    if (levels & 1)
        inputs_high |= 1UL << second;
    GPIO_OUT_CLR = enabled;
    GPIO_OUT_CLR = (1UL << first) | (1UL << second);
    GPIO_OUT_SET = inputs_high;
    if (levels & 4)
        GPIO_OUT_SET = enabled;
    return 0;
}

int crisp_rp2040_gpio_service(int service, int a, int b, int c, int d)
{
    switch (service) {
    case CL_CIRCUIT_DIGITAL_VALUE:
        return crisp_circuit_digital(a, b, c, d);
    case CL_CIRCUIT_MODE:
        return c || d ? -1 : set_mode(a, b);
    case CL_CIRCUIT_WRITE:
        return c || d ? -1 : write_pin(a, b);
    case CL_CIRCUIT_READ:
        return b || c || d || !available(a) || GPIO_CTRL(a) != GPIO_FUNC_SIO ?
            -1 : (GPIO_IN & (1UL << a)) != 0;
    case CL_CIRCUIT_WAIT:
        if (b || c || d) return -1;
        wait_from(TIMER_LOW, (unsigned long)a * 1000UL);
        return 0;
    case CL_CIRCUIT_BUTTON_POLL:
        return crisp_gpio_button_poll(!available(a) || GPIO_CTRL(a) != GPIO_FUNC_SIO ? -1 : (GPIO_IN & (1UL << a)) != 0, b, c, d);
    case CL_CIRCUIT_DEBOUNCE:
        return d ? -1 : crisp_gpio_debounce(a, b, c);
    case CL_CIRCUIT_PWM:
        return pulse_train(a, b, c, d);
    case CL_CIRCUIT_MOTOR:
        return motor(a, b, c, d);
    default:
        return -1;
    }
}
