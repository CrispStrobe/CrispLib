/* SPDX-License-Identifier: MIT */
#define CRISP_DIGITAL_BITS
#define CRISP_DIGITAL_BUTTON
#define CRISP_DIGITAL_KEYS
#include <crisp/circuit_digital.h>
#include <stdint.h>
#include <crisp/circuit.h>
#include <crisp/circuit_devices.h>
#include <crisp/gpio.h>
#ifdef CRISP_L293D_EXAMPLE
#include <crisp/l293d_circuit.h>
#endif

#include "stm32-registers.h"

#if defined(CRISP_GPIO_PERIPHERALS) || defined(CRISP_KEYPAD_EXAMPLE)
#ifdef CRISP_GPIO_PERIPHERALS
#define CRISP_MEASURE_ADC
#endif
#include <crisp/circuit_gadgets.h>
#endif
#ifdef CRISP_GPIO_PERIPHERALS
#include "spi-pins.h"
static struct crisp_spi_bus spi;
#endif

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

#if !defined(CRISP_GPIO_PERIPHERALS) && !defined(CRISP_KEYPAD_EXAMPLE)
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

#endif

int crisp_stm32f030_circuit_init(void)
{
    STM32_GPIO_CLOCK |= STM32_GPIO_CLOCK_MASK;
    STM32_TIMER_CLOCK |= STM32_TIMER_CLOCK_MASK;
    TIM14 = 0;
    TIM14_PRESCALE = STM32_TIM14_PSC;
    TIM14_EVENT = 1;
    TIM14_COUNT = 0;
    last_count = 0;
    elapsed_us = 0;
    TIM14 = 1;
#ifdef CRISP_GPIO_PERIPHERALS
    spi.transfer = 0;
#endif
    return 0;
}

int clcircuit(int service, int a, int b, int c, int d)
{
    switch (service) {
    case CL_CIRCUIT_DIGITAL_VALUE:
        return crisp_circuit_digital(a, b, c, d);
#ifdef CRISP_GPIO_PERIPHERALS
    case CL_CIRCUIT_SHIFT595:
    case CL_CIRCUIT_SHIFT165:
    case CL_CIRCUIT_SEGMENT595:
    case CL_CIRCUIT_SEGMENT595_POINT:
    case CL_CIRCUIT_TMP36_DECI_C:
    case CL_CIRCUIT_TMP36_FROM_MV:
    case CL_CIRCUIT_TMP36_MV:
        return crisp_gpio_peripheral_service(service, a, b, c, d);
    case CL_CIRCUIT_SPI_PINS:
        if (a != SPI_CLOCK || b != SPI_MOSI || c != ADC_SELECT || d != SPI_MISO)
            return -1;
        set_mode(SPI_CLOCK, 1);
        set_mode(SPI_MOSI, 1);
        set_mode(SPI_MISO, 0);
        /* Load the idle level before enabling the chip-select output. */
        set_mode(ADC_SELECT, 0);
        set_level(ADC_SELECT, 1);
        GPIO_MODE = (GPIO_MODE & ~(3UL << (ADC_SELECT * 2))) | (1UL << (ADC_SELECT * 2));
        return bind_spi(&spi, c, d);
    case CL_CIRCUIT_ADC_MV:
        if (b < 1 || b > 5500 || c || d) return -1;
        return crisp_adc_scale_mv(crisp_mcp3008_read(&spi, a, 1), b);
    case CL_CIRCUIT_ADC_READ:
        return c || d ? -1 : crisp_mcp3008_read(&spi, a, b);
#endif
#ifdef CRISP_KEYPAD_EXAMPLE
    case CL_CIRCUIT_KEYPAD4:
        return crisp_gpio_peripheral_service(service, a, b, c, d);
#endif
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
#if !defined(CRISP_GPIO_PERIPHERALS) && !defined(CRISP_KEYPAD_EXAMPLE)
    case CL_CIRCUIT_BUTTON_POLL:
        return crisp_gpio_button_poll(!available(a) ? -1 : (GPIO_INPUT & PIN(a)) != 0, b, c, d);
    case CL_CIRCUIT_DEBOUNCE:
        return d ? -1 : crisp_gpio_debounce(a, b, c);
    case CL_CIRCUIT_PWM:
        return pulse_train(a, crisp_gpio_pwm_on_ms(c, b), c, d);
    case CL_CIRCUIT_MOTOR:
        return motor(a, b, c, d);
#ifdef CRISP_L293D_EXAMPLE
    case CL_CIRCUIT_L293D_BEGIN:
        return d || !available(a) || !available(b) || !available(c) ?
            -1 : crisp_l293d_begin(a, b, c);
    case CL_CIRCUIT_L293D_COMMAND:
        return c || d ? -1 : crisp_l293d_command(a, b);
#endif
    case CL_CIRCUIT_SERVO:
        if (d || crisp_servo_duty(b) < 0 || c < 1 || c > 32767 / 20 || set_mode(a, 1))
            return -1;
        return pulse_train(a, b, 20, c);
#endif
    default:
        return -1;
    }
}
