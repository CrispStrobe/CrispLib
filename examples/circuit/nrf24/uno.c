/* SPDX-License-Identifier: MIT */
/* Uno R3 / ATmega328P. Build with -DRF24_RECEIVER=1 for the motor node.
 * CE D9, CSN D10, SPI D11-D13. Motor bridge inputs D5,D6 and enable D4.
 * Supply the nRF24L01+ at 3.3 V, with local decoupling and a common ground. */
#ifndef F_CPU
#define F_CPU 16000000UL
#endif
#ifndef RF24_RECEIVER
#define RF24_RECEIVER 0
#endif
#include <avr/io.h>
#include <util/delay.h>
#include "crisp/nrf24.h"

#define CE PB1
#define CSN PB2
#define MOTOR_ENABLE PD4
#define MOTOR_FORWARD PD5
#define MOTOR_REVERSE PD6

static int transfer(void *context, const unsigned char *tx, unsigned char *rx, int size)
{
    int i;
    (void)context;
    PORTB &= (unsigned char)~_BV(CSN);
    for (i = 0; i < size; ++i) {
        SPDR = tx[i];
        while (!(SPSR & _BV(SPIF))) {}
        if (rx) rx[i] = SPDR;
        else (void)SPDR;
    }
    PORTB |= _BV(CSN);
    return 0;
}

static int ce(void *context, int level)
{
    (void)context;
    if (level) PORTB |= _BV(CE);
    else PORTB &= (unsigned char)~_BV(CE);
    return 0;
}

static void delay_us(void *context, unsigned int us)
{
    (void)context;
    while (us >= 1000) {
        _delay_ms(1);
        us -= 1000;
    }
    while (us--) _delay_us(1);
}

#if RF24_RECEIVER
static void motor(int direction)
{
    PORTD &= (unsigned char)~(_BV(MOTOR_ENABLE) | _BV(MOTOR_FORWARD) | _BV(MOTOR_REVERSE));
    if (direction > 0) PORTD |= _BV(MOTOR_FORWARD);
    if (direction < 0) PORTD |= _BV(MOTOR_REVERSE);
    if (direction) PORTD |= _BV(MOTOR_ENABLE);
}
#endif

int main(void)
{
    struct crisp_nrf24 radio = {{0, transfer}, ce, delay_us, 0, 0, 0, 0, 0, {0}, {0}};
    const unsigned char address[5] = {0xa1, 0xb2, 0xc3, 0xd4, 0xe5};
    unsigned char value;
#if RF24_RECEIVER
    unsigned int silent = 400;
    DDRD |= _BV(MOTOR_ENABLE) | _BV(MOTOR_FORWARD) | _BV(MOTOR_REVERSE);
    motor(0);
#else
    unsigned char ticks = 0;
#endif
    PORTB |= _BV(CSN);
    DDRB |= _BV(CE) | _BV(CSN) | _BV(PB3) | _BV(PB5);
    SPCR = _BV(SPE) | _BV(MSTR) | _BV(SPR0);
    if (crisp_nrf24_init(&radio, 76, address, 1) ||
        crisp_nrf24_listen(&radio, RF24_RECEIVER)) return 1;
    for (;;) {
#if RF24_RECEIVER
        if (crisp_nrf24_receive(&radio, &value, 1) == 1 && value <= 14) {
            silent = 0;
            motor((int)value - 7);
        } else if (silent < 400 && ++silent == 400) {
            motor(0);
        }
        _delay_ms(1);
#else
        value = ticks < 5 ? 14 : 7;
        if (crisp_nrf24_send(&radio, &value, 1)) return 1;
        if (ticks < 5) ++ticks;
        _delay_ms(100);
#endif
    }
}
