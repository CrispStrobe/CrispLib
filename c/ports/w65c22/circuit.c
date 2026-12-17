/* SPDX-License-Identifier: MIT */
#define CRISP_DIGITAL_BITS
#define CRISP_DIGITAL_BUTTON
#define CRISP_DIGITAL_KEYS
#include <crisp/circuit_digital.h>
#include <limits.h>
#include <crisp/circuit.h>
#include <crisp/gpio.h>
#include <crisp/w65c22_circuit.h>
#ifdef CRISP_W65C22_GADGETS
#define CRISP_MEASURE_ADC
#include <crisp/circuit_gadgets.h>
#include <crisp/w65c22_spi.h>
#endif
#ifdef CRISP_W65C22_L293D
#include <crisp/l293d_circuit.h>
#endif

#ifndef CRISP_VIA_BASE
#define CRISP_VIA_BASE 0x6000U
#endif
#ifndef CRISP_VIA_T1_POLLS
#define CRISP_VIA_T1_POLLS 255
#endif
#if CRISP_VIA_T1_POLLS < 1 || CRISP_VIA_T1_POLLS > 255
#error VIA Timer 1 poll limit must be between 1 and 255
#endif
#define VIA(register) (*(volatile unsigned char *)(CRISP_VIA_BASE + (register)))
#define PORT_B VIA(0)
#define DIRECTION_B VIA(2)
#define TIMER_LOW VIA(4)
#define TIMER_HIGH VIA(5)
#define AUXILIARY VIA(11)
#define INTERRUPT_FLAGS VIA(13)
#define INTERRUPT_ENABLE VIA(14)
#define TIMER_FLAG 0x40

static unsigned char latch;
static int ready;
#ifdef CRISP_W65C22_GADGETS
static struct crisp_spi_bus adc;
#endif

int crisp_w65c22_circuit_init(void)
{
    if (!ready) {
        DIRECTION_B = 0;
        latch = 0;
        PORT_B = latch;
        /* Continuous T1, no PB7 takeover, and live input reads on port B. */
        AUXILIARY = (AUXILIARY & 0x7d) | TIMER_FLAG;
        INTERRUPT_ENABLE = TIMER_FLAG;
        ready = 1;
    }
    return 0;
}

static unsigned char mask_for(int pin)
{
    return pin < 8 || pin > 15 ? 0 : (unsigned char)(1U << (pin - 8));
}

static int is_output(unsigned char mask)
{
    return (DIRECTION_B & mask) != 0;
}

static void drive(unsigned char mask, int high)
{
    if (high)
        latch |= mask;
    else
        latch &= (unsigned char)~mask;
    PORT_B = latch;
}

#ifdef CRISP_W65C22_GADGETS
/* The ADC shares the shift clock. Keep ORB's shadow and the other
 * outputs intact, including the 595 storage clock and the 165 load. */
#define ADC_CLOCK 1
#define ADC_MOSI 2
#define ADC_SELECT 8
#define ADC_MISO 16

static int adc_transfer(void *context, const unsigned char *output,
    unsigned char *input, int count)
{
    int index;
    (void)context;
    if (!output || !input || count != 3)
        return -1;
    drive(ADC_SELECT, 0);
    for (index = 0; index < count; ++index) {
        unsigned char sent = output[index], received = 0;
        int bit;
        for (bit = 0; bit < 8; ++bit) {
            drive(ADC_MOSI, sent & 128);
            drive(ADC_CLOCK, 1);
            received = (unsigned char)((received << 1) | ((PORT_B & ADC_MISO) != 0));
            drive(ADC_CLOCK, 0);
            sent <<= 1;
        }
        input[index] = received;
    }
    drive(ADC_SELECT, 1);
    return 0;
}
#endif

static int wait_ms(int milliseconds)
{
    if (!milliseconds)
        return 0;
    /* In free-run mode the period is latch + two PHI2 cycles. */
    TIMER_LOW = 0xe6;
    TIMER_HIGH = 3;
    while (milliseconds--) {
        unsigned char polls = CRISP_VIA_T1_POLLS;
        while (!(INTERRUPT_FLAGS & TIMER_FLAG)) {
            if (--polls == 0)
                return -2;
        }
        INTERRUPT_FLAGS = TIMER_FLAG;
    }
    return 0;
}

static int pwm(unsigned char mask, int duty, int period, int cycles)
{
    int high = crisp_gpio_pwm_on_ms(period, duty);
    int status = 0;
    if (high < 0 || !is_output(mask) || cycles < 1 || cycles > 32767 / period)
        return -1;
    if (high == 0 || high == period) {
        drive(mask, high != 0);
        status = wait_ms(period * cycles);
    } else {
        while (cycles-- && !status) {
            drive(mask, 1);
            status = wait_ms(high);
            drive(mask, 0);
            if (!status)
                status = wait_ms(period - high);
        }
    }
    drive(mask, 0);
    return status;
}

#ifdef CRISP_W65C22_SERVO
#ifdef CRISP_VIA_ACK_SERVO
unsigned char crisp_via_servo_low, crisp_via_servo_high;
unsigned crisp_via_servo_on_ticks, crisp_via_servo_off_ticks, crisp_via_servo_frames;
extern int crisp_via_servo_run(void);
#endif

static int servo_pulses(unsigned char mask, int width, int frames, int reserved)
{
    if (!mask || width < 1 || width > 2 || frames < 1 || frames > 1000 || reserved)
        return -1;
    crisp_w65c22_circuit_init();
    drive(mask, 0);
    DIRECTION_B |= mask;
#ifdef CRISP_VIA_ACK_SERVO
    crisp_via_servo_low = latch;
    crisp_via_servo_high = latch | mask;
    crisp_via_servo_frames = frames;
    crisp_via_servo_on_ticks = width * 1000U - 2;
    crisp_via_servo_off_ticks = (20 - width) * 1000U - 2;
    return crisp_via_servo_run();
#else
    return pwm(mask, width * 5, 20, frames);
#endif
}
#endif

static int motor(unsigned char enable, unsigned char first, unsigned char second, int command)
{
    int levels = crisp_motor_levels(command);
    unsigned char directions = 0;
    if (levels < 0 || enable == first || enable == second || first == second ||
        !is_output(enable) || !is_output(first) || !is_output(second))
        return -1;
    if (levels & 2) directions |= first;
    if (levels & 1) directions |= second;
    drive(enable, 0);
    latch = (latch & (unsigned char)~(first | second)) | directions;
    PORT_B = latch;
    if (levels & 4)
        drive(enable, 1);
    return 0;
}

int clcircuit(int service, int a, int b, int c, int d)
{
    unsigned char mask;
#ifdef CRISP_W65C22_SERVO
    if (service == CL_CIRCUIT_SERVO)
        return servo_pulses(mask_for(a), b, c, d);
#endif
    if (!ready || a < 0 || b < 0 || c < 0 || d < 0)
        return -1;
#if INT_MAX > 32767
    if (a > 32767 || b > 32767 || c > 32767 || d > 32767)
        return -1;
#endif
    mask = mask_for(a);
    switch (service) {
    case CL_CIRCUIT_DIGITAL_VALUE:
        return crisp_circuit_digital(a, b, c, d);
    case CL_CIRCUIT_MODE:
        #ifdef CRISP_W65C22_GADGETS
        /* The keypad's column pull-ups are external. */
        if (b == 2 && a >= 8 && a <= 11) b = 0;
#endif
        if (!mask || b > 1 || c || d) return -1;
        if (b) {
            drive(mask, 0);
            DIRECTION_B |= mask;
        } else {
            DIRECTION_B &= (unsigned char)~mask;
        }
        return 0;
    case CL_CIRCUIT_WRITE:
        if (!is_output(mask) || b > 1 || c || d) return -1;
        drive(mask, b);
        return 0;
    case CL_CIRCUIT_READ:
        return !mask || b || c || d ? -1 : (PORT_B & mask) != 0;
    case CL_CIRCUIT_WAIT:
        return b || c || d ? -1 : wait_ms(a);
    case CL_CIRCUIT_BUTTON_POLL:
        return crisp_gpio_button_poll(!mask ? -1 : (PORT_B & mask) != 0, b, c, d);
    case CL_CIRCUIT_DEBOUNCE:
        return d ? -1 : crisp_gpio_debounce(a, b, c);
    case CL_CIRCUIT_PWM:
        return pwm(mask, b, c, d);
    case CL_CIRCUIT_MOTOR:
        return motor(mask, mask_for(b), mask_for(c), d);
#ifdef CRISP_W65C22_L293D
    case CL_CIRCUIT_L293D_BEGIN:
        return d ? -1 : crisp_l293d_begin(a, b, c);
    case CL_CIRCUIT_L293D_COMMAND:
        return c || d ? -1 : crisp_l293d_command(a, b);
#endif
#ifdef CRISP_W65C22_GADGETS
    case CL_CIRCUIT_SPI_PINS:
        if (a != 8 || b != 9 || c != 11 || d != 12) return -1;
        drive(ADC_CLOCK | ADC_MOSI, 0);
        drive(ADC_SELECT, 1);
        DIRECTION_B = (DIRECTION_B & (unsigned char)~ADC_MISO) | ADC_CLOCK | ADC_MOSI | ADC_SELECT;
        adc.transfer = adc_transfer;
        return 0;
    case CL_CIRCUIT_ADC_MV:
        if (b < 1 || b > 5500 || c || d) return -1;
        return crisp_adc_scale_mv(crisp_mcp3008_read(&adc, a, 1), b);
    case CL_CIRCUIT_ADC_READ:
        return c || d ? -1 : crisp_mcp3008_read(&adc, a, b);
    case CL_CIRCUIT_KEYPAD4:
        if (a != 12 || b != 8) return -1;
        /* The same port is wired to different devices on the two benches. */
        return crisp_gpio_peripheral_service(service, a, b, c, d);
    default:
        return crisp_gpio_peripheral_service(service, a, b, c, d);
#else
    default:
        return -1;
#endif
    }
}
