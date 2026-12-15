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

struct signal_deadline {
    unsigned int milliseconds, ticks;
};

static struct signal_pin buzzer, relay;
static struct signal_deadline buzzer_deadline, relay_deadline;
static unsigned int last_ticks, scheduled_half, next_edge;
static int scheduled_level;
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

static int set_signal(const struct signal_pin *signal, struct signal_deadline *deadline, int enabled)
{
    if (!signal->number || (enabled != 0 && enabled != 1)) return CRISP_SIGNALS_CONFIG;
    deadline->milliseconds = 0;
    drive(signal, enabled);
    return 0;
}

int clbuzzerbegin(int pin, int active_high)
{
    int result = begin(&buzzer, pin, active_high, relay.number);
    if (!result) buzzer_deadline.milliseconds = 0;
    return result;
}

int clbuzzerset(int enabled) { return set_signal(&buzzer, &buzzer_deadline, enabled); }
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

static void cancel_timed(void)
{
    if (buzzer_deadline.milliseconds) clbuzzersilence();
    if (relay_deadline.milliseconds) clrelaycancel();
}

static int elapsed(struct signal_deadline *deadline, unsigned int ticks)
{
    unsigned int passed;
    if (ticks < deadline->ticks) {
        deadline->ticks -= ticks;
        return 0;
    }
    ticks -= deadline->ticks;
    passed = 1u + ticks / TICKS_PER_MS;
    if (passed >= deadline->milliseconds) return 1;
    deadline->milliseconds -= passed;
    deadline->ticks = TICKS_PER_MS - ticks % TICKS_PER_MS;
    return 0;
}

static void waveform(unsigned int ticks)
{
    if (ticks < next_edge) {
        next_edge -= ticks;
    } else {
        /* Recover the current phase without emitting a burst of old edges. */
        ticks -= next_edge;
        next_edge = scheduled_half;
        if (ticks >= scheduled_half) {
            next_edge -= ticks % scheduled_half;
            if ((ticks / scheduled_half) & 1u) return;
        } else {
            next_edge -= ticks;
        }
        scheduled_level = !scheduled_level;
        drive(&buzzer, scheduled_level);
    }
}

int clsignalspoll(void)
{
    unsigned int now, ticks;
    int activity = 0;
    if (!buzzer_deadline.milliseconds && !relay_deadline.milliseconds) return 0;
    if (!timer_ready()) {
        cancel_timed();
        return CRISP_SIGNALS_CONFIG;
    }
    now = TCNT1;
    ticks = now - last_ticks;
    last_ticks = now;
    if (buzzer_deadline.milliseconds) {
        if (elapsed(&buzzer_deadline, ticks)) {
            clbuzzersilence();
        } else {
            if (scheduled_half) waveform(ticks);
            activity = CRISP_SIGNALS_BUZZER;
        }
    }
    if (relay_deadline.milliseconds) {
        if (elapsed(&relay_deadline, ticks)) clrelaycancel();
        else activity |= CRISP_SIGNALS_RELAY;
    }
    return activity;
}

static int start_timed(const struct signal_pin *signal, struct signal_deadline *deadline, int milliseconds)
{
    if (!timer_ready()) {
        cancel_timed();
        drive(signal, 0);
        return CRISP_SIGNALS_CONFIG;
    }
    deadline->milliseconds = 0;
    if (clsignalspoll() <= 0) last_ticks = TCNT1;
    deadline->milliseconds = (unsigned int)milliseconds;
    deadline->ticks = TICKS_PER_MS;
    drive(signal, 1);
    return 0;
}

int clbuzzerstart(int milliseconds)
{
    int result;
    if (!buzzer.number || milliseconds < 1 || milliseconds > 5000) return CRISP_SIGNALS_CONFIG;
    result = start_timed(&buzzer, &buzzer_deadline, milliseconds);
    if (!result) scheduled_half = 0;
    return result;
}

int clbuzzertonestart(int frequency, int milliseconds)
{
    unsigned int half;
    int result;
    if (!buzzer.number || frequency < 20 || frequency > 5000 ||
        milliseconds < 1 || milliseconds > 2000) return CRISP_SIGNALS_CONFIG;
    half = half_period((unsigned int)frequency);
    result = start_timed(&buzzer, &buzzer_deadline, milliseconds);
    if (!result) {
        scheduled_half = next_edge = half;
        scheduled_level = 1;
    }
    return result;
}

int clrelaypulsestart(int milliseconds)
{
    if (!relay.number || milliseconds < 1 || milliseconds > 5000) return CRISP_SIGNALS_CONFIG;
    return start_timed(&relay, &relay_deadline, milliseconds);
}

static int block_timed(int channel)
{
    unsigned int previous = TCNT1;
    unsigned int polls = 4096u;
    int active;
    do {
        unsigned int now;
        active = clsignalspoll();
        if (active < 0) return active;
        now = TCNT1;
        if (now != previous) {
            previous = now;
            polls = 4096u;
        } else if (--polls == 0) {
            cancel_timed();
            return CRISP_SIGNALS_TIMEOUT;
        }
    } while (active & channel);
    return 0;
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
    if (relay_deadline.milliseconds) {
        result = clbuzzertonestart(frequency, milliseconds);
        return result ? result : block_timed(CRISP_SIGNALS_BUZZER);
    }
    buzzer_deadline.milliseconds = 0;
    if (!timer_ready()) {
        drive(&buzzer, 0);
        return CRISP_SIGNALS_CONFIG;
    }
    result = run_tone(half_period((unsigned int)frequency), milliseconds);
    drive(&buzzer, 0);
    return result;
}

int clrelaybegin(int pin, int active_high)
{
    int result = begin(&relay, pin, active_high, buzzer.number);
    if (!result) relay_deadline.milliseconds = 0;
    return result;
}

int clrelayset(int enabled) { return set_signal(&relay, &relay_deadline, enabled); }
int clrelaycancel(void) { return clrelayset(0); }

int clrelaypulse(int milliseconds)
{
    int result;
    if (!relay.number || milliseconds < 1 || milliseconds > 5000) return CRISP_SIGNALS_CONFIG;
    if (buzzer_deadline.milliseconds) {
        result = clrelaypulsestart(milliseconds);
        return result ? result : block_timed(CRISP_SIGNALS_RELAY);
    }
    relay_deadline.milliseconds = 0;
    if (!timer_ready()) {
        drive(&relay, 0);
        return CRISP_SIGNALS_CONFIG;
    }
    drive(&relay, 1);
    result = clkitwait(milliseconds);
    drive(&relay, 0);
    return result ? CRISP_SIGNALS_TIMEOUT : 0;
}
