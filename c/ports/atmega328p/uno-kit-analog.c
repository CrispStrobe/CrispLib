/* SPDX-License-Identifier: MIT */
#include <avr/io.h>
#include <crisp/uno_kit_analog.h>

#if F_CPU != 16000000UL
#error The Uno analog provider requires a 16 MHz CPU clock.
#endif

/* The ACK AVR probe header only defines the GPIO and timer registers. */
#define ADC_LOW (*(volatile unsigned char *)0x78)
#define ADC_HIGH (*(volatile unsigned char *)0x79)
#define ADC_CONTROL (*(volatile unsigned char *)0x7a)
#define ADC_MUX (*(volatile unsigned char *)0x7c)
#define ADC_DIGITAL_DISABLE (*(volatile unsigned char *)0x7e)
#define ADC_POWER_REDUCTION (*(volatile unsigned char *)0x64)
#define ADC_START 64u
#define ADC_AVCC 64u
#define ADC_ENABLE_128 135u

static unsigned char adc_ready, last_channel;
static volatile const unsigned char *switch_port;
static unsigned char switch_mask;
static struct crisp_analog_curve light_curve, water_curve;

int clanalogbegin(void)
{
    if ((TCCR1A & 3) || (TCCR1B & 31) != 2) return -1;
    ADC_POWER_REDUCTION &= 254u;
    ADC_MUX = ADC_AVCC;
    ADC_CONTROL = ADC_ENABLE_128;
    last_channel = 255u;
    adc_ready = 1;
    return 0;
}

static int convert(void)
{
    unsigned int start, polls = 6000;
    unsigned char low, high;
    ADC_CONTROL |= ADC_START;
    start = TCNT1;
    while (ADC_CONTROL & ADC_START) {
        if ((unsigned int)(TCNT1 - start) >= 4000u || --polls == 0) return -2;
    }
    low = ADC_LOW;
    high = ADC_HIGH;
    return (high << 8) | low;
}

int clanalogread(int channel)
{
    unsigned char mask;
    int result;
    if (!adc_ready || channel < 0 || channel > 5) return -1;
    if (ADC_CONTROL & ADC_START) return -2;
    if (channel != last_channel) {
        mask = (unsigned char)(1u << channel);
        DDRC &= (unsigned char)(255u ^ mask);
        PORTC &= (unsigned char)(255u ^ mask);
        ADC_DIGITAL_DISABLE |= mask;
        ADC_MUX = (unsigned char)(ADC_AVCC | channel);
        result = convert(); /* Discard the first conversion after changing channels. */
        if (result < 0) return result;
        last_channel = (unsigned char)channel;
    }
    return convert();
}

int clanalogscale(int raw, int zero, int full) { return crisp_analog_scale(raw, zero, full); }

int clanalogaxis(int raw, int low, int center, int high, int dead_zone)
{
    return crisp_joystick_axis(raw, low, center, high, dead_zone);
}

int clanalogtemperature(int raw, int high_side) { return crisp_ntc3950_temperature(raw, high_side); }

int cllightcalibrate(int adc0, int lux0, int adc1, int lux1, int adc2, int lux2)
{
    return crisp_analog_curve_set(&light_curve, adc0, lux0, adc1, lux1, adc2, lux2);
}

int cllightlux(int raw) { return crisp_analog_curve_read(&light_curve, raw); }

int clwatercalibrate(int adc0, int mm0, int adc1, int mm1, int adc2, int mm2)
{
    return crisp_analog_curve_set(&water_curve, adc0, mm0, adc1, mm1, adc2, mm2);
}

int clwaterdepth(int raw) { return crisp_analog_curve_read(&water_curve, raw); }

int clanalogswitchbegin(int pin, int pullup)
{
    volatile unsigned char *direction, *output;
    if (pin < 2 || pin > 13 || (pullup != 0 && pullup != 1)) return -1;
    if (pin < 8) {
        direction = &DDRD;
        output = &PORTD;
        switch_port = &PIND;
    } else {
        direction = &DDRB;
        output = &PORTB;
        switch_port = &PINB;
        pin -= 8;
    }
    switch_mask = (unsigned char)(1u << pin);
    *direction &= (unsigned char)(255u ^ switch_mask);
    if (pullup) *output |= switch_mask;
    else *output &= (unsigned char)(255u ^ switch_mask);
    return 0;
}

int clanalogswitchlevel(void) { return switch_port ? !!(*switch_port & switch_mask) : -1; }
