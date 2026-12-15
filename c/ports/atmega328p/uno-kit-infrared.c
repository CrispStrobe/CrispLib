/* SPDX-License-Identifier: MIT */
#include <avr/io.h>
#include <crisp/ir_nec.h>
#include <crisp/uno_kit_infrared.h>

#if F_CPU != 16000000UL
#error The Uno NEC provider requires a 16 MHz CPU clock.
#endif

static struct crisp_ir_nec_capture capture;
static struct crisp_ir_nec_frame event;
static volatile const unsigned char *levels;
static unsigned char mask, has_event;
static unsigned short previous_ticks;
static unsigned long elapsed_us;

static unsigned long elapsed(void)
{
    const unsigned short ticks = TCNT1;
    const unsigned short delta = (unsigned short)(ticks - previous_ticks);
    elapsed_us += delta / 2;
    previous_ticks = (unsigned short)(previous_ticks + (delta & ~1U));
    return elapsed_us;
}

int clirnecbegin(int pin)
{
    volatile unsigned char *direction, *output;
    /* Timer 1 clock select CS12:0 = 010; waveform generation bits zero. */
    if (pin < 2 || pin > 13 || (TCCR1A & 3) || (TCCR1B & 31) != 2) return -1;
    if (pin < 8) {
        direction = &DDRD;
        output = &PORTD;
        levels = &PIND;
    } else {
        direction = &DDRB;
        output = &PORTB;
        levels = &PINB;
        pin -= 8;
    }
    mask = (unsigned char)(1U << pin);
    *direction &= (unsigned char)~mask;
    *output &= (unsigned char)~mask;
    previous_ticks = TCNT1;
    elapsed_us = 0;
    has_event = 0;
    crisp_ir_nec_capture_begin(&capture, (*levels & mask) != 0, 0);
    return 0;
}

int clirnecpoll(void)
{
    int status;
    if (!levels) return -2;
    crisp_ir_nec_capture_edge(&capture, (*levels & mask) != 0, elapsed());
    status = crisp_ir_nec_capture_read(&capture, &event);
    if (status > 0) has_event = 1;
    return status;
}

int clirnecaddressbyte(int high)
{
    if (!has_event || (high != 0 && high != 1)) return -1;
    return (event.address >> (high * 8)) & 255;
}

int clirneccommand(void) { return has_event ? event.command : -1; }
int clirnecextended(void) { return has_event ? event.extended : -1; }

int clirnecend(void)
{
    levels = 0;
    has_event = 0;
    return 0;
}
