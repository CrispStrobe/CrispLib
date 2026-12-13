/* SPDX-License-Identifier: MIT */
#include <avr/io.h>
#include <stdio.h>

extern int crisp_atmega328p_circuit_init(void);
extern int crisp_avr_program(void);
#ifdef CRISP_LCD20_EXAMPLE
extern int crisp_atmega328p_console_put(int octet);
#elif defined(CRISP_AVR_OLED_EXAMPLE)
extern int crisp_oled_console_write(const char *, int);
#endif

static int write_byte(char ch, FILE *stream)
{
    (void)stream;
#ifdef CRISP_LCD20_EXAMPLE
    if (crisp_atmega328p_console_put((unsigned char)ch))
        return 0;
#elif defined(CRISP_AVR_OLED_EXAMPLE)
    if (crisp_oled_console_write(&ch, 1))
        return 0;
#endif
    while (!(UCSR0A & _BV(UDRE0))) {}
    UDR0 = ch;
    return 0;
}

int main(void)
{
    static FILE console = FDEV_SETUP_STREAM(write_byte, 0, _FDEV_SETUP_WRITE);
    UBRR0 = 103;
    UCSR0B = _BV(TXEN0);
    UCSR0C = _BV(UCSZ01) | _BV(UCSZ00);
    stdout = &console;
    if (crisp_atmega328p_circuit_init())
        return 1;
    return crisp_avr_program();
}
