/* SPDX-License-Identifier: MIT */
#ifdef __SDCC_mcs51
#include <8052.h>
#define SETB(bit) ((bit) = 1)
#define CLRB(bit) ((bit) = 0)
#define GETB(bit) (bit)
#else
#include <stc89.h>
#endif
#include <crisp/circuit.h>
#include <crisp/gpio.h>
#include <crisp/l293d_circuit.h>

/* STC89C52RC reset leaves the quasi-bidirectional Port 1 latch high.
 * Keep a shadow so a low external input never clears its output latch
 * when writing another pin. The provider owns Port 1 and Timer 0. */
#ifdef CRISP_STC89_GPIO_PERIPHERALS
#define CRISP_STC89_SHIFT
#define CRISP_STC89_ADC
#endif

#ifdef CRISP_STC89_SERVO
#include "servo-circuit.h"
#else
static unsigned char port_latch = 0xff;
#if !defined(CRISP_STC89_I2C) && !defined(CRISP_STC89_SPI)
static unsigned char outputs;
#endif

#if (defined(CRISP_STC89_I2C) || defined(CRISP_STC89_SPI)) && !defined(__SDCC_mcs51)
/* ACK EM BASIC has less stack headroom above the I²C byte routines. */
#define drive(mask, high) do { \
    if (high) port_latch |= (mask); else port_latch &= (unsigned char)~(mask); \
    P1 = port_latch; \
} while (0)
#else
static void drive(unsigned char mask, int high)
{
    if (high)
        port_latch |= mask;
    else
        port_latch &= (unsigned char)~mask;
    P1 = port_latch;
}

#endif

static int wait_ms(int milliseconds)
{
    /* 22.1184 MHz / 12, rounded to 1843 timer ticks per millisecond. */
    while (milliseconds-- > 0) {
        unsigned polls = 4096;
        CLRB(TR0);
        CLRB(ET0);
        TMOD = (TMOD & 0xf0) | 1;
        CLRB(TF0);
        TH0 = 0xf8;
        TL0 = 0xcd;
        SETB(TR0);
        while (!GETB(TF0) && --polls)
            ;
        CLRB(TR0);
        if (!polls)
            return -2;
    }
    return 0;
}

#if !defined(CRISP_STC89_I2C) && !defined(CRISP_STC89_SPI)
static unsigned char pin_mask(int pin)
{
    return pin >= 0 && pin < 8 ? (unsigned char)(1 << pin) : 0;
}

#ifdef CRISP_STC89_GPIO_MOTOR
/* P1.6 resets high. The schematic inverts it so the bridge starts disabled. */
static void drive_output(unsigned char mask, int high)
{
    drive(mask, mask == 0x40 ? !high : high);
}
#else
#define drive_output(mask, high) drive(mask, high)
#endif

static int gadget_mode(int pin, int mode)
{
    unsigned char mask = pin_mask(pin);
    if (!mask || mode < 0 || mode > 2)
        return -1;
    if (mode == 1) {
        drive_output(mask, 0);
        outputs |= mask;
    } else {
        outputs &= (unsigned char)~mask;
        drive(mask, 1);
    }
    return 0;
}

static int gadget_write(int pin, int level)
{
    unsigned char mask = pin_mask(pin);
    if (!(outputs & mask) || level < 0 || level > 1)
        return -1;
    drive_output(mask, level);
    return 0;
}

static int gadget_read(int pin)
{
    unsigned char mask = pin_mask(pin);
    if (!mask)
        return -1;
#ifdef CRISP_STC89_GPIO_MOTOR
    if (mask == 0x40 && (outputs & mask))
        return (P1 & mask) == 0;
#endif
    return (P1 & mask) != 0;
}

#endif

#if !defined(CRISP_STC89_SHIFT) && !defined(CRISP_STC89_ADC) && !defined(CRISP_STC89_KEYPAD) && !defined(CRISP_STC89_I2C) && !defined(CRISP_STC89_SPI)
#if defined(CRISP_STC89_LED_PWM) || defined(CRISP_STC89_GPIO_MOTOR)
static int led_pulses(int pin, int duty, int period, int cycles)
{
    unsigned char mask = pin_mask(pin);
    int high = crisp_gpio_pwm_on_ms(period, duty);
    int status = 0;
    if (!(outputs & mask) || high < 0 || cycles < 1 || cycles > 32767 / period)
        return -1;

    if (!high || high == period) {
        drive_output(mask, high != 0);
        status = wait_ms(period * cycles);
    } else {
        while (cycles-- > 0 && !status) {
            drive_output(mask, 1);
            status = wait_ms(high);
            drive_output(mask, 0);
            if (!status) status = wait_ms(period - high);
        }
    }
    drive_output(mask, 0);
    return status;
}
#endif
#if !defined(CRISP_STC89_LED_PWM)
static int motor(int enable, int first, int second, int command)
{
    unsigned char en = pin_mask(enable);
    unsigned char a = pin_mask(first);
    unsigned char b = pin_mask(second);
    unsigned char pins = en | a | b;
    int levels = crisp_motor_levels(command);
    if (!en || !a || !b || en == a || en == b || a == b ||
        (outputs & pins) != pins || levels < 0)
        return -1;

    drive_output(en, 0);
    drive_output(a, levels & 2);
    drive_output(b, levels & 1);
    if (levels & 4)
        drive_output(en, 1);
    return 0;
}
#endif

#endif

#ifdef CRISP_STC89_ADC
#define ADC_CLOCK 0x04
#define ADC_MOSI  0x08
#define ADC_MISO  0x10
#define ADC_CS    0x40

static unsigned char adc_ready;

static unsigned char adc_octet(unsigned char output)
{
    unsigned char bit, value = 0;
    for (bit = 128; bit; bit >>= 1) {
        drive(ADC_MOSI, output & bit);
        drive(ADC_CLOCK, 1);
        value = (value << 1) | ((P1 & ADC_MISO) != 0);
        drive(ADC_CLOCK, 0);
    }
    return value;
}

static int read_adc(int channel, int single_ended)
{
    unsigned char high, low;
    if (!adc_ready || channel < 0 || channel > 7 || single_ended < 0 || single_ended > 1)
        return -1;

    /* MCP3008 mode 0. Start, mode/channel, then the remaining result bits. */
    drive(ADC_CS, 0);
    adc_octet(1);
    high = adc_octet((unsigned char)(single_ended * 128 + channel * 16));
    low = adc_octet(0);
    drive(ADC_CS, 1);
    return (high & 3) * 256 + low;
}

static int setup_adc(int clk, int mosi, int cs, int miso)
{
    if (clk != 2 || mosi != 3 || cs != 6 || miso != 4)
        return -1;
    drive(ADC_CS | ADC_MISO, 1);
    drive(ADC_CLOCK | ADC_MOSI, 0);
    adc_ready = 1;
    return 0;
}
#endif

#if defined(CRISP_STC89_SHIFT) || defined(CRISP_STC89_ADC) || defined(CRISP_STC89_KEYPAD)
#define CRISP_GADGET_GPIO
#ifdef CRISP_STC89_ADC
#define CRISP_GADGET_ADC_READ(channel) read_adc(channel, 1)
#define CRISP_MEASURE_ADC
#endif
#include <crisp/circuit_gadgets.h>
#endif

#if !defined(CRISP_STC89_I2C) && !defined(CRISP_STC89_SPI) && !defined(CRISP_STC89_SERVO)
#ifdef CRISP_STC89_SHIFT
#define CRISP_DIGITAL_BITS
#endif
#ifdef CRISP_STC89_KEYPAD
#define CRISP_DIGITAL_KEYS
#endif
#if !defined(CRISP_STC89_SHIFT) && !defined(CRISP_STC89_ADC) && !defined(CRISP_STC89_KEYPAD)
#define CRISP_DIGITAL_BUTTON
#endif
#if defined(CRISP_DIGITAL_BITS) || defined(CRISP_DIGITAL_BUTTON) || defined(CRISP_DIGITAL_KEYS)
#define CRISP_STC89_DIGITAL_VALUES
#include <crisp/circuit_digital.h>
#endif
#endif

#ifdef CRISP_STC89_I2C
#include "i2c-circuit.h"
#elif defined(CRISP_STC89_SPI)
#include "spi-circuit.h"
#else
int clcircuit(int service, int a, int b, int c, int d)
{
    switch (service) {
#ifdef CRISP_STC89_DIGITAL_VALUES
    case CL_CIRCUIT_DIGITAL_VALUE:
        return crisp_circuit_digital(a, b, c, d);
#endif
#ifdef CRISP_STC89_SHIFT
    case CL_CIRCUIT_SHIFT595:
        return crisp_shift595(a, b, c, d);
    case CL_CIRCUIT_SHIFT165:
        return d ? -1 : crisp_shift165(a, b, c);
    case CL_CIRCUIT_SEGMENT595:
        return crisp_segment595(a, b, c, d, 0);
    case CL_CIRCUIT_SEGMENT595_POINT:
        return d < 0 || d > 33 ? -1 : crisp_segment595(a, b, c, d / 2, d % 2);
#endif
#ifdef CRISP_STC89_ADC
    case CL_CIRCUIT_TMP36_DECI_C:
    case CL_CIRCUIT_TMP36_FROM_MV:
        return crisp_gpio_peripheral_service(service, a, b, c, d);
    case CL_CIRCUIT_TMP36_MV:
        return c || d ? -1 : crisp_tmp36_mv(a, b);
    case CL_CIRCUIT_SPI_PINS:
        return setup_adc(a, b, c, d);
    case CL_CIRCUIT_ADC_MV:
        if (b < 1 || b > 5500 || c || d) return -1;
        return crisp_adc_scale_mv(read_adc(a, 1), b);
    case CL_CIRCUIT_ADC_READ:
        return c || d ? -1 : read_adc(a, b);
#endif
#ifdef CRISP_STC89_KEYPAD
    case CL_CIRCUIT_KEYPAD4:
        return c || d || a > 4 || b > 4 ? -1 : crisp_keypad4(a, b);
#endif
    case CL_CIRCUIT_WAIT:
        return a < 0 || b || c || d ? -1 : wait_ms(a);
#if !defined(CRISP_STC89_SHIFT) && !defined(CRISP_STC89_ADC) && !defined(CRISP_STC89_KEYPAD) && !defined(CRISP_STC89_I2C) && !defined(CRISP_STC89_SPI)
    case CL_CIRCUIT_MODE:
        return c || d ? -1 : gadget_mode(a, b);
    case CL_CIRCUIT_WRITE:
        return c || d ? -1 : gadget_write(a, b);
    case CL_CIRCUIT_READ:
        return b || c || d ? -1 : gadget_read(a);
    case CL_CIRCUIT_BUTTON_POLL:
        return crisp_gpio_button_poll(gadget_read(a), b, c, d);
    case CL_CIRCUIT_DEBOUNCE:
        return d ? -1 : crisp_gpio_debounce(a, b, c);
#if defined(CRISP_STC89_LED_PWM) || defined(CRISP_STC89_GPIO_MOTOR)
    case CL_CIRCUIT_PWM:
        return led_pulses(a, b, c, d);
#endif
#ifndef CRISP_STC89_LED_PWM
    case CL_CIRCUIT_MOTOR:
        return motor(a, b, c, d);
    case CL_CIRCUIT_L293D_BEGIN:
        return d ? -1 : crisp_l293d_begin(a, b, c);
    case CL_CIRCUIT_L293D_COMMAND:
        return c || d ? -1 : crisp_l293d_command(a, b);
#endif
#endif
    default:
        return -1;
    }
}
#endif

#endif
