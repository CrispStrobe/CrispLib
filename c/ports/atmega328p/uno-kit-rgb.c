/* SPDX-License-Identifier: MIT */
#include <avr/io.h>
#include <crisp/rgb_led.h>
#include <crisp/uno_kit_rgb.h>

#if F_CPU != 16000000UL
#error The Uno RGB provider requires a 16 MHz CPU clock.
#endif

/* ATmega328P data addresses, including the registers absent from ACK's
 * minimal AVR header. Timer1 remains available to the native kit clock. */
#define RGB_TCCR0A (*(volatile unsigned char *)0x44)
#define RGB_TCCR0B (*(volatile unsigned char *)0x45)
#define RGB_OCR0A (*(volatile unsigned char *)0x47)
#define RGB_OCR0B (*(volatile unsigned char *)0x48)
#define RGB_TCCR2A (*(volatile unsigned char *)0xb0)
#define RGB_TCCR2B (*(volatile unsigned char *)0xb1)
#define RGB_OCR2B (*(volatile unsigned char *)0xb4)
#define RGB_PINS ((1u << 6) | (1u << 5) | (1u << 3))

static unsigned char color[3], brightness;
static int initialized, common_anode;

static void write_channel(unsigned char duty, unsigned char pin_mask,
                          volatile unsigned char *mode, unsigned char shift,
                          volatile unsigned char *compare)
{
    unsigned char settings = *mode & (unsigned char)~(3u << shift);
    if (duty == 0 || duty == 255) {
        if (duty == 255) PORTD |= pin_mask;
        else PORTD &= (unsigned char)~pin_mask;
        *mode = settings;
    } else {
        *compare = duty;
        *mode = settings | (unsigned char)(2u << shift);
    }
}

static void update(void)
{
    write_channel(crisp_rgb_duty(color[0], brightness, common_anode),
                  1u << 6, &RGB_TCCR0A, 6, &RGB_OCR0A);
    write_channel(crisp_rgb_duty(color[1], brightness, common_anode),
                  1u << 5, &RGB_TCCR0A, 4, &RGB_OCR0B);
    write_channel(crisp_rgb_duty(color[2], brightness, common_anode),
                  1u << 3, &RGB_TCCR2A, 4, &RGB_OCR2B);
}

int clrgbbegin(int polarity)
{
    if (polarity != 0 && polarity != 1) return -1;
    common_anode = polarity;
    if (common_anode) PORTD |= RGB_PINS;
    else PORTD &= (unsigned char)(255u ^ RGB_PINS);
    RGB_TCCR0A = 1;
    RGB_TCCR2A = 1;
    /* Phase-correct PWM, TOP 255 and /64 on both timers (about 490 Hz). */
    RGB_TCCR0B = 3;
    RGB_TCCR2B = 4;
    DDRD |= RGB_PINS;
    color[0] = color[1] = color[2] = 0;
    brightness = 255;
    initialized = 1;
    return 0;
}

int clrgbwrite(int red, int green, int blue)
{
    if (!initialized || red < 0 || red > 255 || green < 0 || green > 255 ||
        blue < 0 || blue > 255) return -1;
    color[0] = (unsigned char)red;
    color[1] = (unsigned char)green;
    color[2] = (unsigned char)blue;
    update();
    return 0;
}

int clrgbbrightness(int level)
{
    if (!initialized || level < 0 || level > 255) return -1;
    brightness = (unsigned char)level;
    update();
    return 0;
}

int clrgbclear(void)
{
    return clrgbwrite(0, 0, 0);
}
