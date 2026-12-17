/* SPDX-License-Identifier: MIT */
#define CRISP_DIGITAL_BITS
#define CRISP_DIGITAL_BUTTON
#define CRISP_DIGITAL_KEYS
#include <crisp/circuit_digital.h>
#include <stdint.h>
#include <crisp/circuit.h>
#include <crisp/gpio.h>
#include <crisp/l293d_circuit.h>
#if defined(CRISP_MICROBIT_KEYPAD) || defined(CRISP_MICROBIT_GPIO_PERIPHERALS)
#define CRISP_MEASURE_ADC
#include <crisp/circuit_gadgets.h>
#include "timer1.h"
#endif
#if defined(CRISP_MICROBIT_SERVO) || defined(CRISP_MICROBIT_BASIC_GPIO)
#include "timer1.h"
#endif
#ifdef CRISP_MICROBIT_GPIO_PERIPHERALS
#include "spi-pins.h"
static struct crisp_spi_bus spi;
#endif

#ifndef REG
#define REG(address) (*(volatile uint32_t *)(uintptr_t)(address))
#endif
#define GPIO_OUT 0x504u
#define GPIO_OUTSET 0x508u
#define GPIO_OUTCLR 0x50cu
#define GPIO_IN 0x510u
#define GPIO_DIR 0x514u
#define GPIO_PIN_CNF 0x700u
#define GPIO_OUTPUT 3u
#define GPIO_PULL_UP (3u << 2)
#define CLOCK_LFCLK_START REG(0x40000008u)
#define CLOCK_LFCLK_STARTED REG(0x40000104u)
#define RTC0_START REG(0x4000b000u)
#define RTC0_STOP REG(0x4000b004u)
#define RTC0_CLEAR REG(0x4000b008u)
#define RTC0_COUNTER REG(0x4000b504u)
#define RTC0_PRESCALER REG(0x4000b508u)

struct pin {
    uint32_t port;
    unsigned number;
};

/* micro:bit V2 edge numbers map to the nRF52833 GPIO ports and bits. */
static struct pin edge_pin(int number)
{
    switch (number) {
    case 0:  return (struct pin){0x50000000u, 2};
    case 1:  return (struct pin){0x50000000u, 3};
    case 2:  return (struct pin){0x50000000u, 4};
    case 8:  return (struct pin){0x50000000u, 10};
    case 12: return (struct pin){0x50000000u, 12};
    case 13: return (struct pin){0x50000000u, 17};
    case 14: return (struct pin){0x50000000u, 1};
    case 15: return (struct pin){0x50000000u, 13};
    case 16: return (struct pin){0x50000300u, 2};
    default: return (struct pin){0, 0};
    }
}

static uint32_t bit(struct pin pin)
{
    return 1u << pin.number;
}

static int is_output(struct pin pin)
{
    return pin.port && (REG(pin.port + GPIO_DIR) & bit(pin));
}

static void write_pin(struct pin pin, int high)
{
    REG(pin.port + (high ? GPIO_OUTSET : GPIO_OUTCLR)) = bit(pin);
}

static int wait_ms(int milliseconds)
{
    if (!milliseconds)
        return 0;
    if (!CLOCK_LFCLK_STARTED) {
        unsigned polls = 32768u;
        CLOCK_LFCLK_START = 1;
        while (!CLOCK_LFCLK_STARTED)
            if (--polls == 0)
                return -2;
    }

    /* RTC0 uses the 32.768 kHz clock. Round up to a whole RTC tick. */
    const uint32_t ticks = ((uint32_t)milliseconds * 32768u + 999u) / 1000u;
    uint32_t last = 0;
    unsigned polls = 32768u;
    RTC0_STOP = 1;
    RTC0_PRESCALER = 0;
    RTC0_CLEAR = 1;
    RTC0_START = 1;
    for (;;) {
        uint32_t now = RTC0_COUNTER;
        if (now >= ticks)
            break;
        if (now != last) {
            last = now;
            polls = 32768u;
        } else if (--polls == 0) {
            RTC0_STOP = 1;
            return -2;
        }
    }
    RTC0_STOP = 1;
    return 0;
}

static int motor(int enable, int first, int second, int command)
{
    struct pin en = edge_pin(enable), in1 = edge_pin(first), in2 = edge_pin(second);
    int levels = crisp_motor_levels(command);
    if (levels < 0 || enable == first || enable == second || first == second ||
        !is_output(en) || !is_output(in1) || !is_output(in2))
        return -1;
    write_pin(en, 0);
    write_pin(in1, levels & 2);
    write_pin(in2, levels & 1);
    if (levels & 4)
        write_pin(en, 1);
    return 0;
}

#ifdef CRISP_MICROBIT_KEYPAD
static int rows[4];
static int rows_ready;

int crisp_microbit_gpio_init(void)
{
    rows_ready = 0;
    microbit_timer_start();
    return 0;
}

static int distinct_pins(const int *pins, int count)
{
    int i, j;
    for (i = 0; i < count; ++i) {
        if (!edge_pin(pins[i]).port)
            return 0;
        for (j = 0; j < i; ++j)
            if (pins[i] == pins[j])
                return 0;
    }
    return 1;
}

static int keypad_rows(int a, int b, int c, int d)
{
    int pins[4] = {a, b, c, d};
    int i;
    if (!distinct_pins(pins, 4))
        return -1;
    for (i = 0; i < 4; ++i)
        rows[i] = pins[i];
    rows_ready = 1;
    return 0;
}

static void keypad_settle(void)
{
    const unsigned long start = microbit_micros(0);
    while (microbit_micros(0) - start < 3u) {}
}

static int keypad_columns(int a, int b, int c, int d)
{
    int pins[8] = {rows[0], rows[1], rows[2], rows[3], a, b, c, d};
    if (!rows_ready || !distinct_pins(pins, 8))
        return -1;
    return crisp_scan_keypad4(pins, keypad_settle);
}
#endif

#ifdef CRISP_MICROBIT_GPIO_PERIPHERALS
int crisp_microbit_gpio_init(void)
{
    spi_init_pin(&adc, 1, 1);
    spi.transfer = 0;
    microbit_timer_start();
    return 0;
}
#endif

#if defined(CRISP_MICROBIT_SERVO) || defined(CRISP_MICROBIT_BASIC_GPIO)
int crisp_microbit_gpio_init(void)
{
    microbit_timer_start();
    return 0;
}

static int wait_from(uint32_t start, uint32_t duration)
{
    unsigned polls = 8192u;
    uint32_t previous = start;
    for (;;) {
        uint32_t now = microbit_micros(0);
        if ((uint32_t)(now - start) >= duration) return 0;
        if (now != previous) {
            previous = now;
            polls = 8192u;
        } else if (!--polls) {
            return -2;
        }
    }
}

#ifdef CRISP_MICROBIT_SERVO
static int servo_pulses(int number, int width, int frames)
{
    struct pin pin = edge_pin(number);
    int status;
    uint32_t start;
    if (!pin.port || (width != 1 && width != 2) || frames < 1 || frames > 1000)
        return -1;
    write_pin(pin, 0);
    REG(pin.port + GPIO_PIN_CNF + 4u * pin.number) = GPIO_OUTPUT;
    start = microbit_micros(0);
    while (frames--) {
        write_pin(pin, 1);
        status = wait_from(start, (uint32_t)width * 1000u);
        write_pin(pin, 0);
        if (status) return status;
        status = wait_from(start, 20000u);
        if (status) return status;
        start += 20000u;
    }
    return 0;
}
#endif

#ifdef CRISP_MICROBIT_BASIC_GPIO
static int led_pulses(int number, int duty, int period, int cycles)
{
    struct pin pin = edge_pin(number);
    int high = crisp_gpio_pwm_on_ms(period, duty);
    uint32_t start, frame;
    int status;
    if (high < 0 || cycles < 1 || cycles > 32767 / period || !is_output(pin))
        return -1;

    start = microbit_micros(0);
    frame = (uint32_t)period * 1000u;
    if (high == 0 || high == period) {
        write_pin(pin, high != 0);
        status = wait_from(start, frame * (uint32_t)cycles);
        write_pin(pin, 0);
        return status;
    }
    while (cycles-- > 0) {
        write_pin(pin, 1);
        status = wait_from(start, (uint32_t)high * 1000u);
        write_pin(pin, 0);
        if (status) return status;
        status = wait_from(start, frame);
        if (status) return status;
        start += frame;
    }
    return 0;
}
#endif
#endif

int clcircuit(int service, int a, int b, int c, int d)
{
    struct pin pin;
    switch (service) {
    case CL_CIRCUIT_DIGITAL_VALUE:
        return crisp_circuit_digital(a, b, c, d);
#ifdef CRISP_MICROBIT_KEYPAD
    case CL_CIRCUIT_KEYPAD4_ROWS:
        return keypad_rows(a, b, c, d);
    case CL_CIRCUIT_KEYPAD4_COLS:
        return keypad_columns(a, b, c, d);
#endif
#ifdef CRISP_MICROBIT_GPIO_PERIPHERALS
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
        spi_init_pin(&mosi, 1, 0);
        spi_init_pin(&miso, 0, 0);
        spi_init_pin(&clock, 1, 0);
        return bind_spi(&spi, c, d);
    case CL_CIRCUIT_ADC_MV:
        if (b < 1 || b > 5500 || c || d) return -1;
        return crisp_adc_scale_mv(crisp_mcp3008_read(&spi, a, 1), b);
    case CL_CIRCUIT_ADC_READ:
        return c || d ? -1 : crisp_mcp3008_read(&spi, a, b);
#endif
    case CL_CIRCUIT_MODE:
        pin = edge_pin(a);
        if (!pin.port || b < 0 || b > 2 || c || d)
            return -1;
        if (b == 1)
            write_pin(pin, 0);
        REG(pin.port + GPIO_PIN_CNF + 4u * pin.number) =
            b == 1 ? GPIO_OUTPUT : b == 2 ? GPIO_PULL_UP : 0;
        return 0;
    case CL_CIRCUIT_WRITE:
        pin = edge_pin(a);
        if (!is_output(pin) || b < 0 || b > 1 || c || d)
            return -1;
        write_pin(pin, b);
        return 0;
    case CL_CIRCUIT_BUTTON_POLL:
        pin = edge_pin(a);
        if (!pin.port) return -1;
        return crisp_gpio_button_poll((REG(pin.port + GPIO_IN) & bit(pin)) != 0, b, c, d);
    case CL_CIRCUIT_READ:
        pin = edge_pin(a);
        if (!pin.port || b || c || d)
            return -1;
        return (REG(pin.port + (is_output(pin) ? GPIO_OUT : GPIO_IN)) & bit(pin)) != 0;
    case CL_CIRCUIT_WAIT:
        return a < 0 || a > 32767 || b || c || d ? -1 : wait_ms(a);
    case CL_CIRCUIT_DEBOUNCE:
        return d ? -1 : crisp_gpio_debounce(a, b, c);
#ifdef CRISP_MICROBIT_SERVO
    case CL_CIRCUIT_SERVO:
        return d ? -1 : servo_pulses(a, b, c);
#endif
#ifdef CRISP_MICROBIT_BASIC_GPIO
    case CL_CIRCUIT_PWM:
        return led_pulses(a, b, c, d);
#endif
    case CL_CIRCUIT_MOTOR:
        return motor(a, b, c, d);
    case CL_CIRCUIT_L293D_BEGIN:
        return d || !edge_pin(a).port || !edge_pin(b).port || !edge_pin(c).port ?
            -1 : crisp_l293d_begin(a, b, c);
    case CL_CIRCUIT_L293D_COMMAND:
        return c || d ? -1 : crisp_l293d_command(a, b);
    default:
        return -1;
    }
}
