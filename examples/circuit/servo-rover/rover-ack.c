/* SPDX-License-Identifier: MIT */
/* ACK C, with both wheel signals on P1.0 and P1.1. */
#if defined(__stc89)
#include <stc89.h>
/* STC89C52RC: 22.1184 MHz crystal, with 12T mode selected in the ISP. */
#define FRAME_TICKS 36864u
#define TICKS_NUMERATOR 1152UL
#define FALL_LEAD_TICKS 32u /* Reserve time for polling and writing P1 on the 12T core. */
#elif defined(__stc12)
#include <stc12.h>
/* STC12C5A60S2: 11.0592 MHz crystal, Timer 0 at Fosc/12. */
#define FRAME_TICKS 18432u
#define TICKS_NUMERATOR 576UL
#define FALL_LEAD_TICKS 0u
#else
#error Select the ACK stc89 or stc12 target
#endif

#define LEFT_PIN 0x01u
#define RIGHT_PIN 0x02u
#define BOTH_PINS (LEFT_PIN | RIGHT_PIN)
#define LEFT_STOP_US 1500u
#define RIGHT_STOP_US 1500u
#define PULSE_TICKS(width) ((unsigned)(((width) * TICKS_NUMERATOR + 312UL) / 625UL))

/* Sample the two-byte timer without tearing at a low-byte wrap. */
#define TIMER_COUNT(value) do { \
    unsigned char high, low; \
    do { \
        high = TH0; \
        low = TL0; \
    } while (high != TH0); \
    (value) = ((unsigned)high << 8) | low; \
} while (0)

static void drive(unsigned first, unsigned second, unsigned frames)
{
    unsigned char first_pins = LEFT_PIN;
    unsigned start, now, first_edge, second_edge;

    if (first == second) {
        first_pins = BOTH_PINS;
    } else if (second < first) {
        unsigned saved = first;
        first = second;
        second = saved;
        first_pins = RIGHT_PIN;
    }

    while (frames--) {
        TIMER_COUNT(start);
        first_edge = start + first - FALL_LEAD_TICKS;
        second_edge = start + second - FALL_LEAD_TICKS;
        P1 |= BOTH_PINS;
        do {
            TIMER_COUNT(now);
        } while ((now - first_edge) & 0x8000u);
        P1 &= (unsigned char)~first_pins;
        if (first_pins != BOTH_PINS) {
            do {
                TIMER_COUNT(now);
            } while ((now - second_edge) & 0x8000u);
            P1 &= (unsigned char)~BOTH_PINS;
        }
        do {
            TIMER_COUNT(now);
        } while ((unsigned)(now - start) < FRAME_TICKS);
    }
}

void roverinit(void)
{
    unsigned now;

    P1 &= (unsigned char)~BOTH_PINS;
    CLRB(TR0);
    CLRB(ET0);
#if defined(__stc12)
    AUXR &= 0x7fu; /* Select Fosc/12 for Timer 0. */
    P1ASF &= (unsigned char)~BOTH_PINS;
    P1M1 &= (unsigned char)~BOTH_PINS;
    P1M0 |= BOTH_PINS;
#endif
    TMOD = (TMOD & 0xf0u) | 1u;
    TH0 = 0;
    TL0 = 0;
    SETB(TR0);
    do {
        TIMER_COUNT(now);
    } while (now < FRAME_TICKS);
}

#if defined(ACK_ROVER_BINDINGS)
static int valid_pulse(unsigned width)
{
    return width >= 500u && width <= 2500u;
}

int rovermove(unsigned left, unsigned right, unsigned frames)
{
    if (!valid_pulse(left) || !valid_pulse(right) || !frames || frames > 1000u)
        return -1;
    drive(PULSE_TICKS(left), PULSE_TICKS(right), frames);
    return 0;
}

void roverhold(unsigned left, unsigned right)
{
    unsigned left_ticks, right_ticks;

    left_ticks = valid_pulse(left) ? PULSE_TICKS(left) : PULSE_TICKS(LEFT_STOP_US);
    right_ticks = valid_pulse(right) ? PULSE_TICKS(right) : PULSE_TICKS(RIGHT_STOP_US);
    for (;;) drive(left_ticks, right_ticks, 25u);
}

#if defined(ACK_ROVER_BASIC)
/* ACK BASIC CALL pushes argument references in reverse order. */
void rbinit(int *status)
{
    roverinit();
    *status = 0;
}

void rbmove(int *status, const int *frames, const int *right, const int *left)
{
    *status = rovermove((unsigned)*left, (unsigned)*right, (unsigned)*frames);
}

void rbhold(const int *right, const int *left)
{
    roverhold((unsigned)*left, (unsigned)*right);
}
#endif
#else
int main(void)
{
    unsigned side;
    roverinit();
    drive(PULSE_TICKS(LEFT_STOP_US), PULSE_TICKS(RIGHT_STOP_US), 25u);
    for (side = 0; side < 4; ++side) {
        drive(PULSE_TICKS(LEFT_STOP_US + 200u), PULSE_TICKS(RIGHT_STOP_US - 200u), 50u);
        drive(PULSE_TICKS(LEFT_STOP_US), PULSE_TICKS(RIGHT_STOP_US), 10u);
        drive(PULSE_TICKS(LEFT_STOP_US + 150u), PULSE_TICKS(RIGHT_STOP_US + 150u), 25u);
        drive(PULSE_TICKS(LEFT_STOP_US), PULSE_TICKS(RIGHT_STOP_US), 10u);
    }
    for (;;) drive(PULSE_TICKS(LEFT_STOP_US), PULSE_TICKS(RIGHT_STOP_US), 25u);
}
#endif
