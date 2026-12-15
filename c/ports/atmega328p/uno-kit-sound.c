/* SPDX-License-Identifier: MIT */
#include <avr/io.h>
#include <crisp/uno_kit_analog.h>
#include <crisp/uno_kit_sound.h>

#if F_CPU != 16000000UL
#error The Uno sound provider requires a 16 MHz CPU clock.
#endif

static struct crisp_sound_window window;
static int ao = -1;
static volatile const unsigned char *do_port;
static unsigned char do_mask, do_active_high;

static void configure_digital(int pin, int active_high)
{
    volatile unsigned char *direction, *output;
    if (pin < 0) {
        do_port = 0;
        return;
    }
    if (pin < 8) {
        direction = &DDRD;
        output = &PORTD;
        do_port = &PIND;
    } else {
        direction = &DDRB;
        output = &PORTB;
        do_port = &PINB;
        pin -= 8;
    }
    do_mask = (unsigned char)(1u << pin);
    *direction &= (unsigned char)(255u ^ do_mask);
    *output &= (unsigned char)(255u ^ do_mask);
    do_active_high = (unsigned char)active_high;
}

int clsoundbegin(int analog_channel, int digital_pin, int active_high)
{
    if (analog_channel < -1 || analog_channel > 5 ||
        (digital_pin != -1 && (digital_pin < 2 || digital_pin > 13)) ||
        (analog_channel == -1 && digital_pin == -1) ||
        (active_high != 0 && active_high != 1)) return CRISP_SOUND_ERROR;
    if (analog_channel >= 0 && clanalogbegin()) return CRISP_SOUND_ERROR;
    ao = analog_channel;
    configure_digital(digital_pin, active_high);
    window.samples = 0;
    window.ready = 0;
    return 0;
}

int clsoundwindow(int samples, int trigger, int release)
{
    if (ao < 0 || samples < 2 || trigger < 1 || trigger > 1023 || release < 0)
        return CRISP_SOUND_ERROR;
    return crisp_sound_window_begin(&window, (unsigned int)samples,
                                    (unsigned int)trigger, (unsigned int)release);
}

int clsoundraw(void) { return ao < 0 ? CRISP_SOUND_ERROR : clanalogread(ao); }

int clsoundpoll(void)
{
    int sample;
    if (!window.samples) return CRISP_SOUND_ERROR;
    sample = clsoundraw();
    if (sample < 0) return sample;
    return crisp_sound_window_push(&window, (unsigned int)sample);
}

int clsoundpeak(void)
{
    unsigned int peak;
    return crisp_sound_window_peak(&window, &peak) ? CRISP_SOUND_ERROR : (int)peak;
}

int clsoundactive(void) { return crisp_sound_window_active(&window); }

int clsoundcomparator(void)
{
    if (!do_port) return CRISP_SOUND_ERROR;
    return crisp_sound_comparator((*do_port & do_mask) != 0, do_active_high);
}
