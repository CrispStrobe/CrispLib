/* SPDX-License-Identifier: MIT */
/* STC89C52RC with a 22.1184 MHz crystal and 12T mode. Build with SDCC. */
#include <8052.h>

#define LEFT_PIN 0x01u  /* P1.0 */
#define RIGHT_PIN 0x02u /* P1.1 */
#define BOTH_PINS (LEFT_PIN | RIGHT_PIN)
#define LEFT_STOP_US 1500u
#define RIGHT_STOP_US 1500u
#define FRAME_TICKS 36864u /* 20 ms at 22.1184 MHz / 12 */
#define FALL_LEAD_TICKS 16u /* Time to observe the deadline and clear the port bits. */
/* Use constant pulse widths to keep 32-bit division out of the frame loop. */
#define US_TO_TICKS(width) ((unsigned)(((width) * 1152UL + 312UL) / 625UL))

static inline unsigned timer0_count(void)
{
    unsigned char high, low;
    do {
        high = TH0;
        low = TL0;
    } while (high != TH0);
    return ((unsigned)high << 8) | low;
}

static inline void wait_elapsed(unsigned start, unsigned ticks)
{
    /* Each wait is shorter than one 16-bit timer wrap. */
    while ((unsigned)(timer0_count() - start) < ticks) {}
}

static inline void wait_edge(unsigned deadline)
{
    /* Each pulse is shorter than half a timer cycle. */
    while ((timer0_count() - deadline) & 0x8000u) {}
}

static void drive(unsigned first, unsigned second, unsigned frames)
{
    unsigned char first_pins = LEFT_PIN;

    if (first == second) {
        first_pins = BOTH_PINS;
    } else if (second < first) {
        unsigned previous_first = first;
        first_pins = RIGHT_PIN;
        first = second;
        second = previous_first;
    }

    while (frames--) {
        unsigned start = timer0_count();
        unsigned first_edge = start + first - FALL_LEAD_TICKS;
        unsigned second_edge = start + second - FALL_LEAD_TICKS;
        P1 |= BOTH_PINS;
        wait_edge(first_edge);
        P1 &= (unsigned char)~first_pins;
        if (first_pins != BOTH_PINS) {
            wait_edge(second_edge);
            P1 &= (unsigned char)~BOTH_PINS;
        }
        wait_elapsed(start, FRAME_TICKS);
    }
}

void main(void)
{
    unsigned side;
    const unsigned left_stop = US_TO_TICKS(LEFT_STOP_US);
    const unsigned right_stop = US_TO_TICKS(RIGHT_STOP_US);

    P1 &= (unsigned char)~BOTH_PINS;
    TR0 = 0;
    ET0 = 0;
    TMOD = (TMOD & 0xf0u) | 1u;
    TH0 = 0;
    TL0 = 0;
    TR0 = 1;
    wait_elapsed(0u, FRAME_TICKS);

    drive(left_stop, right_stop, 25u);
    for (side = 0; side < 4; ++side) {
        drive(US_TO_TICKS(LEFT_STOP_US + 200u), US_TO_TICKS(RIGHT_STOP_US - 200u), 50u);
        drive(left_stop, right_stop, 10u);
        drive(US_TO_TICKS(LEFT_STOP_US + 150u), US_TO_TICKS(RIGHT_STOP_US + 150u), 25u);
        drive(left_stop, right_stop, 10u);
    }
    for (;;) drive(left_stop, right_stop, 25u);
}
