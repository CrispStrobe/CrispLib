/* SPDX-License-Identifier: MIT */
/* STM32F030F4, reset HSI at 8 MHz. Register map from ST RM0360. */
#include <stdint.h>
#include <crisp/circuit.h>
#include <crisp/circuit_devices.h>
#include <crisp/gpio.h>

#define REG(address) (*(volatile uint32_t *)(address))
#define GPIO_MODE REG(0x48000000UL)
#define GPIO_PULL REG(0x4800000cUL)
#define GPIO_INPUT REG(0x48000010UL)
#define GPIO_SET_RESET REG(0x48000018UL)
#define TIM14 REG(0x40002000UL)
#define TIM14_EVENT REG(0x40002014UL)
#define TIM14_COUNT REG(0x40002024UL)
#define TIM14_PRESCALE REG(0x40002028UL)
#define PIN(bit) (1UL << (bit))

static uint16_t last_count;
static uint32_t elapsed_us;

static uint32_t micros(void)
{
    uint16_t count = (uint16_t)TIM14_COUNT;
    elapsed_us += (uint16_t)(count - last_count);
    last_count = count;
    return elapsed_us;
}

static void wait_from(uint32_t start, uint32_t interval)
{
    /* Frequent counter reads extend TIM14 through any 16-bit rollover. */
    while (micros() - start < interval) {}
}

static int available(int pin)
{
    /* PA9 and PA10 are reserved for the USART1 console. */
    return pin >= 0 && pin <= 7;
}

static int is_output(int pin)
{
    return available(pin) && ((GPIO_MODE >> (pin * 2)) & 3U) == 1;
}

static int set_mode(int pin, int mode)
{
    unsigned shift;
    uint32_t mask;
    if (!available(pin) || mode < 0 || mode > 2)
        return -1;
    shift = (unsigned)pin * 2;
    mask = 3UL << shift;
    if (mode == 1)
        GPIO_SET_RESET = PIN(pin + 16);
    GPIO_PULL = (GPIO_PULL & ~mask) | ((uint32_t)(mode == 2) << shift);
    GPIO_MODE = (GPIO_MODE & ~mask) | ((uint32_t)(mode == 1) << shift);
    return 0;
}

static void set_level(int pin, int high)
{
    GPIO_SET_RESET = PIN(high ? pin : pin + 16);
}

static int pulse_train(int pin, int high, int period, int cycles)
{
    uint32_t frame_us, high_us, started;
    int i;
    if (high < 0 || cycles < 1 || cycles > 32767 / period || !is_output(pin))
        return -1;

    frame_us = (uint32_t)period * 1000U;
    if (high == 0 || high == period) {
        started = micros();
        set_level(pin, high != 0);
        wait_from(started, frame_us * (uint32_t)cycles);
    } else {
        high_us = (uint32_t)high * 1000U;
        started = micros();
        for (i = 0; i < cycles; ++i) {
            set_level(pin, 1);
            wait_from(started, high_us);
            set_level(pin, 0);
            wait_from(started, frame_us);
            started += frame_us;
        }
    }
    set_level(pin, 0);
    return 0;
}

static int motor(int enable, int first, int second, int command)
{
    int levels = crisp_motor_levels(command);
    if (levels < 0 || enable == first || enable == second || first == second ||
        !is_output(enable) || !is_output(first) || !is_output(second))
        return -1;

    set_level(enable, 0);
    /* Change both direction inputs in a single BSRR write with EN low. */
    GPIO_SET_RESET = PIN(levels & 2 ? first : first + 16) |
        PIN(levels & 1 ? second : second + 16);
    if (levels & 4)
        set_level(enable, 1);
    return 0;
}

int crisp_stm32f030_circuit_init(void)
{
    REG(0x40021014UL) |= PIN(17); /* GPIOA */
    REG(0x4002101cUL) |= PIN(8);  /* TIM14 */
    TIM14 = 0;
    TIM14_PRESCALE = 7;
    TIM14_EVENT = 1;
    TIM14_COUNT = 0;
    last_count = 0;
    elapsed_us = 0;
    TIM14 = 1;
    return 0;
}

int clcircuit(int service, int a, int b, int c, int d)
{
    switch (service) {
    case CL_CIRCUIT_MODE:
        return c || d ? -1 : set_mode(a, b);
    case CL_CIRCUIT_WRITE:
        if (c || d || !is_output(a) || (b != 0 && b != 1))
            return -1;
        set_level(a, b);
        return 0;
    case CL_CIRCUIT_READ:
        return b || c || d || !available(a) ? -1 : (GPIO_INPUT & PIN(a)) != 0;
    case CL_CIRCUIT_WAIT:
        if (a < 0 || a > 32767 || b || c || d)
            return -1;
        wait_from(micros(), (uint32_t)a * 1000U);
        return 0;
    case CL_CIRCUIT_DEBOUNCE:
        return d ? -1 : crisp_gpio_debounce(a, b, c);
    case CL_CIRCUIT_PWM:
        return pulse_train(a, crisp_gpio_pwm_on_ms(c, b), c, d);
    case CL_CIRCUIT_MOTOR:
        return motor(a, b, c, d);
    case CL_CIRCUIT_SERVO:
        if (d || crisp_servo_duty(b) < 0 || c < 1 || c > 32767 / 20 || set_mode(a, 1))
            return -1;
        return pulse_train(a, b, 20, c);
    default:
        return -1;
    }
}
