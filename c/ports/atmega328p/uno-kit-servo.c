/* SPDX-License-Identifier: MIT */
#include <crisp/uno_kit_servo.h>
#include "uno-kit-timer1.h"

#if F_CPU != 16000000UL
#error The native Uno SG90 provider requires a 16 MHz CPU clock.
#endif

/* ATmega328P data-space addresses for both avr-gcc and ACK AVR. */
#define REG8(address) (*(volatile unsigned char *)(address))
#define DDR_B REG8(0x24)
#define PORT_B REG8(0x25)
#define TIMER_MASK REG8(0x6f)
#define TIMER_A REG8(0x80)
#define TIMER_B REG8(0x81)
#define COUNTER_LOW 0x84u
#define TOP_LOW 0x86u
#define COMPARE_A_LOW 0x88u
#define COMPARE_B_LOW 0x8au

#define D9_MASK 2u
#define D10_MASK 4u
#define TIMER_DIV_8 2u
#define FAST_PWM_A 0x82u
#define FAST_PWM_B 0x22u
#define FAST_PWM_CLOCK 0x1au
#define FRAME_TICKS 40000u
#define TICKS_PER_MS 2000u

static int pin;
static int minimum = 1000, maximum = 2000, pulse;
static unsigned char saved_clock;
static unsigned int saved_counter, saved_top, saved_compare_a, saved_compare_b;

static unsigned int read_word(unsigned int address)
{
    unsigned int low = REG8(address);
    return low | (unsigned int)REG8(address + 1u) << 8;
}

static void write_word(unsigned int address, unsigned int value)
{
    REG8(address + 1u) = (unsigned char)(value >> 8);
    REG8(address) = (unsigned char)value;
}

static unsigned char signal_mask(int selected)
{
    return (unsigned char)(selected == 9 ? D9_MASK : D10_MASK);
}

static void set_pulse(int microseconds)
{
    pulse = microseconds;
    write_word(pin == 9 ? COMPARE_A_LOW : COMPARE_B_LOW, 2u * (unsigned int)microseconds);
}

static int valid_range(int low, int high)
{
    return low >= 544 && high <= 2400 && low < high;
}

int clsg90endpoints(int low, int high)
{
    if (!valid_range(low, high)) return CRISP_SG90_INVALID;
    minimum = low;
    maximum = high;
    if (pin) {
        if (pulse < minimum) set_pulse(minimum);
        else if (pulse > maximum) set_pulse(maximum);
    }
    return CRISP_SG90_OK;
}

int clsg90attach(int selected, int low, int high)
{
    unsigned char mask;
    if ((selected != 9 && selected != 10) || !valid_range(low, high)) return CRISP_SG90_INVALID;
    if (selected == pin) return clsg90endpoints(low, high);
    if (pin) clsg90detach();
    if (TIMER_A != 0 || (TIMER_B != 0 && TIMER_B != TIMER_DIV_8) || TIMER_MASK != 0)
        return CRISP_SG90_TIMER;

    saved_clock = TIMER_B;
    TIMER_B = 0;
    saved_counter = read_word(COUNTER_LOW);
    saved_top = read_word(TOP_LOW);
    saved_compare_a = read_word(COMPARE_A_LOW);
    saved_compare_b = read_word(COMPARE_B_LOW);
    pin = selected;
    minimum = low;
    maximum = high;
    mask = signal_mask(pin);
    PORT_B &= (unsigned char)~mask;
    DDR_B |= mask;
    /* Load the compare value before enabling its PWM double buffer. The
     * first clock tick wraps to BOTTOM and starts the first 20 ms frame. */
    set_pulse(minimum + (maximum - minimum) / 2);
    write_word(TOP_LOW, FRAME_TICKS - 1u);
    write_word(COUNTER_LOW, FRAME_TICKS - 1u);
    TIMER_A = (unsigned char)(pin == 9 ? FAST_PWM_A : FAST_PWM_B);
    TIMER_B = FAST_PWM_CLOCK;
    return CRISP_SG90_OK;
}

int clsg90begin(int selected) { return clsg90attach(selected, minimum, maximum); }

int clsg90pulse(int microseconds)
{
    if (!pin || microseconds < minimum || microseconds > maximum) return CRISP_SG90_INVALID;
    set_pulse(microseconds);
    return CRISP_SG90_OK;
}

int clsg90angle(int degrees)
{
    int span, offset;
    if (!pin || degrees < 0 || degrees > 180) return CRISP_SG90_INVALID;
    span = maximum - minimum;
    /* Split the division so every intermediate fits the Uno's int. */
    offset = (span / 180) * degrees + ((span % 180) * degrees + 90) / 180;
    return clsg90pulse(minimum + offset);
}

int clsg90read(void) { return pin ? pulse : CRISP_SG90_INVALID; }
int clsg90attached(void) { return pin != 0; }

int clsg90detach(void)
{
    if (!pin) return CRISP_SG90_OK;
    TIMER_B = 0;
    PORT_B &= (unsigned char)~signal_mask(pin);
    TIMER_A = 0;
    write_word(TOP_LOW, saved_top);
    write_word(COMPARE_A_LOW, saved_compare_a);
    write_word(COMPARE_B_LOW, saved_compare_b);
    write_word(COUNTER_LOW, saved_counter);
    TIMER_B = saved_clock;
    pin = 0;
    return CRISP_SG90_OK;
}

static unsigned int tick_delta(unsigned int origin, unsigned int now)
{
    /* In PWM mode the counter wraps after 40000 clocks instead of 65536. */
    if (pin && now < origin) return now + (FRAME_TICKS - origin);
    return now - origin;
}

int clsg90wait(int milliseconds)
{
    unsigned int start, polls;
    if (milliseconds < 0) return CRISP_SG90_INVALID;
    if (!milliseconds) return CRISP_SG90_OK;
    if (pin) {
        if (TIMER_B != FAST_PWM_CLOCK || TIMER_A != (pin == 9 ? FAST_PWM_A : FAST_PWM_B))
            return CRISP_SG90_TIMER;
    } else if (TIMER_B != TIMER_DIV_8 || TIMER_A != 0) return CRISP_SG90_TIMER;

    start = uno_kit_timer_ticks();
    while (milliseconds-- > 0) {
        polls = 4096u;
        while (tick_delta(start, uno_kit_timer_ticks()) < TICKS_PER_MS) {
            if (--polls == 0) return CRISP_SG90_TIMEOUT;
        }
        start += TICKS_PER_MS;
        if (pin && start >= FRAME_TICKS) start -= FRAME_TICKS;
    }
    return CRISP_SG90_OK;
}
