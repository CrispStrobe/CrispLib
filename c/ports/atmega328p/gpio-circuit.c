/* SPDX-License-Identifier: MIT */
#define CRISP_DIGITAL_BITS
#define CRISP_DIGITAL_BUTTON
#define CRISP_DIGITAL_KEYS
#include <crisp/circuit_digital.h>
#include <avr/io.h>
#include <crisp/circuit.h>
#include <crisp/gpio.h>
#include <crisp/l293d_circuit.h>
#ifdef CRISP_AVR_GPIO_PERIPHERALS
#define CRISP_MEASURE_ADC
#include <crisp/circuit_gadgets.h>
/* Timer 1 advances every four microseconds on the GPIO profile. */
#define CRISP_AVR_SPI_TICKS 2U
#include "spi-pins.h"

static struct crisp_spi_bus spi;
#endif

#if F_CPU != 16000000UL
#error The ATmega328P GPIO provider requires a 16 MHz clock
#endif

struct gpio_pin {
    volatile unsigned char *direction;
    volatile unsigned char *output;
    volatile const unsigned char *input;
    unsigned char mask;
};

static int gpio_pin(int pin, struct gpio_pin *gpio)
{
    if (pin < 2 || pin > 19)
        return 0;
#ifdef CRISP_AVR_GPIO_PERIPHERALS
    if (spi.transfer && (pin == SPI_CLOCK || pin == SPI_MOSI || pin == 9 || pin == 12))
        return 0;
#endif
    if (pin <= 7) {
        gpio->direction = &DDRD;
        gpio->output = &PORTD;
        gpio->input = &PIND;
    } else if (pin <= 13) {
        gpio->direction = &DDRB;
        gpio->output = &PORTB;
        gpio->input = &PINB;
        pin -= 8;
    } else {
        gpio->direction = &DDRC;
        gpio->output = &PORTC;
        gpio->input = &PINC;
        pin -= 14;
    }
    gpio->mask = _BV(pin);
    return 1;
}

int crisp_atmega328p_circuit_init(void)
{
    /* Normal mode, 16 MHz / 64 = 250 counter ticks per millisecond. */
    TCCR1B = 0;
    TIMSK1 = 0;
    TCCR1A = 0;
    TCNT1 = 0;
    TCCR1B = _BV(CS11) | _BV(CS10);
#ifdef CRISP_AVR_GPIO_PERIPHERALS
    spi.transfer = 0;
#endif
    return 0;
}

static void drive(const struct gpio_pin *gpio, int high)
{
    if (high)
        *gpio->output |= gpio->mask;
    else
        *gpio->output &= (unsigned char)~gpio->mask;
}

static int is_output(const struct gpio_pin *gpio)
{
    return (*gpio->direction & gpio->mask) != 0;
}

static int wait_ms(int milliseconds)
{
    unsigned start = TCNT1;
    while (milliseconds--) {
        unsigned polls = 4096;
        while ((unsigned)(TCNT1 - start) < 250U) {
            if (--polls == 0)
                return -2;
        }
        start += 250U;
    }
    return 0;
}

static int led_pulses(int pin, int duty, int period, int cycles)
{
    struct gpio_pin gpio;
    int high = crisp_gpio_pwm_on_ms(period, duty);
    int status;
    if (high < 0 || cycles < 1 || cycles > 32767 / period ||
        !gpio_pin(pin, &gpio) || !is_output(&gpio))
        return -1;

    if (high == 0 || high == period) {
        drive(&gpio, high != 0);
        status = wait_ms(period * cycles);
        drive(&gpio, 0);
        return status;
    }
    while (cycles-- > 0) {
        drive(&gpio, 1);
        status = wait_ms(high);
        drive(&gpio, 0);
        if (status) return status;
        status = wait_ms(period - high);
        if (status) return status;
    }
    return 0;
}

static int motor(int enable, int first, int second, int command)
{
    struct gpio_pin en, in1, in2;
    int levels = crisp_motor_levels(command);
    if (levels < 0 || enable == first || enable == second || first == second ||
        !gpio_pin(enable, &en) || !gpio_pin(first, &in1) || !gpio_pin(second, &in2) ||
        !is_output(&en) || !is_output(&in1) || !is_output(&in2))
        return -1;
    drive(&en, 0);
    drive(&in1, levels & 2);
    drive(&in2, levels & 1);
    if (levels & 4)
        drive(&en, 1);
    return 0;
}

#ifdef CRISP_AVR_SERVO
static int wait_ticks(unsigned start, unsigned ticks)
{
    unsigned polls = 1024, previous = start;
    for (;;) {
        unsigned now = TCNT1;
        if ((unsigned)(now - start) >= ticks) return 0;
        if (now != previous) {
            previous = now;
            polls = 1024;
        } else if (!--polls) {
            return -2;
        }
    }
}

static int servo_pulses(int pin, int pulse_ms, int frames)
{
    struct gpio_pin gpio;
    int status = 0;
    unsigned start;
    if (pulse_ms < 1 || pulse_ms > 2 || frames < 1 || frames > 1000 || !gpio_pin(pin, &gpio))
        return -1;
    drive(&gpio, 0);
    *gpio.direction |= gpio.mask;
    start = TCNT1;
    while (frames-- > 0) {
        drive(&gpio, 1);
        status = wait_ticks(start, (unsigned)pulse_ms * 250U);
        drive(&gpio, 0);
        if (status) return status;
        status = wait_ticks(start, 5000U);
        if (status) return status;
        start += 5000U;
    }
    return 0;
}
#endif

int clcircuit(int service, int a, int b, int c, int d)
{
    struct gpio_pin gpio;
    switch (service) {
    case CL_CIRCUIT_DIGITAL_VALUE:
        return crisp_circuit_digital(a, b, c, d);
#ifdef CRISP_AVR_GPIO_PERIPHERALS
    case CL_CIRCUIT_SHIFT595:
    case CL_CIRCUIT_SHIFT165:
    case CL_CIRCUIT_SEGMENT595:
    case CL_CIRCUIT_SEGMENT595_POINT:
    case CL_CIRCUIT_KEYPAD4:
    case CL_CIRCUIT_TMP36_DECI_C:
    case CL_CIRCUIT_TMP36_FROM_MV:
    case CL_CIRCUIT_TMP36_MV:
        return crisp_gpio_peripheral_service(service, a, b, c, d);
    case CL_CIRCUIT_SPI_PINS:
        if (a != SPI_CLOCK || b != SPI_MOSI || c != 9 || d != 12) return -1;
        if (!spi.transfer)
            init_spi(_BV(PB1));
        return bind_spi(&spi, c, d);
    case CL_CIRCUIT_ADC_MV:
        if (b < 1 || b > 5500 || c || d) return -1;
        return crisp_adc_scale_mv(crisp_mcp3008_read(&spi, a, 1), b);
    case CL_CIRCUIT_ADC_READ:
        return c || d ? -1 : crisp_mcp3008_read(&spi, a, b);
#endif
    case CL_CIRCUIT_MODE:
        if (!gpio_pin(a, &gpio) || b < 0 || b > 2 || c || d) return -1;
        if (b == 1) {
            drive(&gpio, 0);
            *gpio.direction |= gpio.mask;
        } else {
            *gpio.direction &= (unsigned char)~gpio.mask;
            drive(&gpio, b == 2);
        }
        return 0;
    case CL_CIRCUIT_WRITE:
        if (!gpio_pin(a, &gpio) || !is_output(&gpio) || b < 0 || b > 1 || c || d) return -1;
        drive(&gpio, b);
        return 0;
    case CL_CIRCUIT_READ:
        if (!gpio_pin(a, &gpio) || b || c || d) return -1;
        return (*gpio.input & gpio.mask) != 0;
    case CL_CIRCUIT_WAIT:
        return a < 0 || b || c || d ? -1 : wait_ms(a);
#ifdef CRISP_AVR_SERVO
    case CL_CIRCUIT_SERVO:
        return d ? -1 : servo_pulses(a, b, c);
#endif
    case CL_CIRCUIT_BUTTON_POLL:
        return crisp_gpio_button_poll(!gpio_pin(a, &gpio) ? -1 : (*gpio.input & gpio.mask) != 0, b, c, d);
    case CL_CIRCUIT_DEBOUNCE:
        return d ? -1 : crisp_gpio_debounce(a, b, c);
    case CL_CIRCUIT_PWM:
        return led_pulses(a, b, c, d);
    case CL_CIRCUIT_MOTOR:
        return motor(a, b, c, d);
    case CL_CIRCUIT_L293D_BEGIN:
        return d ? -1 : crisp_l293d_begin(a, b, c);
    case CL_CIRCUIT_L293D_COMMAND:
        return c || d ? -1 : crisp_l293d_command(a, b);
    default:
        return -1;
    }
}
