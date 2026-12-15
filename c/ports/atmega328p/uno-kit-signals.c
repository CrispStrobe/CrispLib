/* SPDX-License-Identifier: MIT */
#include <avr/io.h>
#include <crisp/uno_kit_language.h>
#include <crisp/uno_kit_signals.h>

#if F_CPU != 16000000UL
#error The Uno signals provider requires a 16 MHz CPU clock.
#endif

#define TICKS_PER_MS 2000u

struct signal_pin {
    volatile unsigned char *direction;
    volatile unsigned char *port;
    unsigned char mask;
    unsigned char active_high;
    int number;
};

static struct signal_pin buzzer, relay;
/* Separate storage keeps both deadlines live across the output call on
 * the ACK AVR backend. Tone generation runs only in the foreground. */
static volatile unsigned int tone_ms_start, tone_edge;

static int timer_ready(void)
{
    return (TCCR1A & 3) == 0 && (TCCR1B & 31) == 2;
}

static void drive(const struct signal_pin *signal, int enabled)
{
    if (enabled == signal->active_high) *signal->port |= signal->mask;
    else *signal->port &= (unsigned char)~signal->mask;
}

static int begin(struct signal_pin *signal, int pin, int active_high, int other)
{
    int bit = pin;
    if (pin < 2 || pin > 13 || pin == other || (active_high != 0 && active_high != 1))
        return CRISP_SIGNALS_CONFIG;
    if (signal->number && signal->number != pin) {
        drive(signal, 0);
        *signal->direction &= (unsigned char)~signal->mask;
    }
    if (pin < 8) {
        signal->direction = &DDRD;
        signal->port = &PORTD;
    } else {
        signal->direction = &DDRB;
        signal->port = &PORTB;
        bit -= 8;
    }
    signal->mask = (unsigned char)(1u << bit);
    signal->active_high = (unsigned char)active_high;
    signal->number = pin;
    drive(signal, 0);
    *signal->direction |= signal->mask;
    return 0;
}

static int set_signal(const struct signal_pin *signal, int enabled)
{
    if (!signal->number || (enabled != 0 && enabled != 1)) return CRISP_SIGNALS_CONFIG;
    drive(signal, enabled);
    return 0;
}

int clbuzzerbegin(int pin, int active_high) { return begin(&buzzer, pin, active_high, relay.number); }
int clbuzzerset(int enabled) { return set_signal(&buzzer, enabled); }
int clbuzzersilence(void) { return clbuzzerset(0); }

static unsigned int half_period(unsigned int frequency)
{
    /* Timer ticks per half-cycle: round(1000000 / frequency). Start the
     * remainder with the high half of the 32-bit numerator and divide the
     * remaining bits into a 16-bit quotient on AVR. */
    unsigned int remainder = (unsigned int)(1000000UL >> 16);
    unsigned int low = (unsigned int)(1000000UL & 65535UL) + frequency / 2u;
    unsigned int quotient = 0;
    unsigned int i;
    for (i = 0; i < 16; ++i) {
        remainder = (remainder << 1) | (low >> 15);
        low <<= 1;
        quotient <<= 1;
        if (remainder >= frequency) {
            remainder -= frequency;
            quotient |= 1;
        }
    }
    return quotient;
}

static int run_tone(unsigned int half, int milliseconds)
{
    unsigned int now, polls;
    int high = 1;
    tone_ms_start = TCNT1;
    tone_edge = tone_ms_start;
    drive(&buzzer, high);
    while (milliseconds-- > 0) {
        polls = 4096u;
        for (;;) {
            now = TCNT1;
            if ((unsigned int)(now - tone_ms_start) >= TICKS_PER_MS) break;
            if (--polls == 0) return CRISP_SIGNALS_TIMEOUT;
            if ((unsigned int)(now - tone_edge) >= half) {
                tone_edge += half;
                high = !high;
                drive(&buzzer, high);
            }
        }
        tone_ms_start += TICKS_PER_MS;
    }
    return 0;
}

int clbuzzertone(int frequency, int milliseconds)
{
    int result;
    if (!buzzer.number || frequency < 20 || frequency > 5000 ||
        milliseconds < 1 || milliseconds > 2000) return CRISP_SIGNALS_CONFIG;
    if (!timer_ready()) {
        drive(&buzzer, 0);
        return CRISP_SIGNALS_CONFIG;
    }
    result = run_tone(half_period((unsigned int)frequency), milliseconds);
    drive(&buzzer, 0);
    return result;
}

int clrelaybegin(int pin, int active_high) { return begin(&relay, pin, active_high, buzzer.number); }
int clrelayset(int enabled) { return set_signal(&relay, enabled); }

int clrelaypulse(int milliseconds)
{
    int result;
    if (!relay.number || milliseconds < 1 || milliseconds > 5000) return CRISP_SIGNALS_CONFIG;
    if (!timer_ready()) {
        drive(&relay, 0);
        return CRISP_SIGNALS_CONFIG;
    }
    drive(&relay, 1);
    result = clkitwait(milliseconds);
    drive(&relay, 0);
    return result ? CRISP_SIGNALS_TIMEOUT : 0;
}
