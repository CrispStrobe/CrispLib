/* SPDX-License-Identifier: MIT */
#include <avr/io.h>
#include <crisp/uno_kit_pir.h>

#if F_CPU != 16000000UL
#error The Uno PIR provider requires a 16 MHz CPU clock.
#endif

#define TICKS_PER_MS 2000u

static struct crisp_pir pir;
static volatile const unsigned char *levels;
static unsigned char mask;
static unsigned int previous_ticks, fraction;
static unsigned long elapsed_ms;

static int timer_ready(void)
{
    return (TCCR1A & 3) == 0 && (TCCR1B & 31) == 2;
}

static unsigned long timestamp(void)
{
    unsigned int ticks = TCNT1;
    unsigned int delta = ticks - previous_ticks;
    unsigned int milliseconds = delta / TICKS_PER_MS;
    previous_ticks = ticks;
    fraction += delta % TICKS_PER_MS;
    if (fraction >= TICKS_PER_MS) {
        fraction -= TICKS_PER_MS;
        ++milliseconds;
    }
    elapsed_ms += milliseconds;
    return elapsed_ms;
}

int clpirbegin(int pin, int warmup_seconds)
{
    volatile unsigned char *direction, *port;
    if (!timer_ready() || pin < 2 || pin > 13 || warmup_seconds < 0) return CRISP_PIR_ERROR;
    if (pin < 8) {
        direction = &DDRD;
        port = &PORTD;
        levels = &PIND;
    } else {
        direction = &DDRB;
        port = &PORTB;
        levels = &PINB;
        pin -= 8;
    }
    mask = (unsigned char)(1u << pin);
    *direction &= (unsigned char)~mask;
    *port &= (unsigned char)~mask;
    previous_ticks = TCNT1;
    fraction = 0;
    elapsed_ms = 0;
    return crisp_pir_begin(&pir, 0, (unsigned long)warmup_seconds * 1000UL);
}

int clpirpoll(void)
{
    unsigned long now = 0;
    if (!levels) return CRISP_PIR_ERROR;
    if (!crisp_pir_ready(&pir)) {
        if (!timer_ready()) return CRISP_PIR_ERROR;
        now = timestamp();
    }
    return crisp_pir_update(&pir, (*levels & mask) != 0, now);
}

int clpirready(void) { return crisp_pir_ready(&pir); }
int clpirlevel(void) { return crisp_pir_level(&pir); }
