/* SPDX-License-Identifier: MIT */
#include <crisp/ir_nec.h>
#include <crisp/uno_kit_infrared_tx.h>

#if (defined(__AVR_ATmega328P__) || defined(__ACK)) && F_CPU == 16000000UL
#include <avr/io.h>

/* The ACK target's small AVR header omits Timer 2. These are ATmega328P
 * data-space addresses, as used by the rest of that header. */
#ifndef TCCR2A
#define TCCR2A _SFR8(0xb0)
#define TCCR2B _SFR8(0xb1)
#define TCNT2  _SFR8(0xb2)
#define OCR2A  _SFR8(0xb3)
#define OCR2B  _SFR8(0xb4)
#define ASSR   _SFR8(0xb6)
#define TIMSK2 _SFR8(0x70)
#define TIFR2  _SFR8(0x37)
#define PRR    _SFR8(0x64)
#endif

#define IR_PIN 8U
#define OC2B_PWM 0x20U
#define PWM_MODE_A 3U
#define PWM_MODE_B 10U
#define PWM_TOP 52U
#define PWM_COMPARE 17U
#define TIMER_OVERFLOW 1U

static int send_pulses(unsigned int *pulses, int count)
{
    unsigned char mode_a, mode_b, counter, compare_a, compare_b;
    int i;
    unsigned int cycles;
    /* Reject either compare output, any Timer 2 interrupt or async use. */
    if (TIMSK2 || (TCCR2A & 0xf0U) || (ASSR & 0x60U) || (PRR & 0x40U)) return -2;
    /* One period is 53 half-microseconds at 16 MHz / 8. Do the
     * conversions before starting the timer so gates switch promptly. */
    for (i = 0; i < count; ++i) pulses[i] = (pulses[i] * 2U + 26U) / 53U;

    mode_a = TCCR2A;
    mode_b = TCCR2B;
    compare_a = OCR2A;
    compare_b = OCR2B;
    TCCR2B = 0;
    counter = TCNT2;
    PORTD &= 255U ^ IR_PIN;
    DDRD |= IR_PIN;
    TCCR2A = 0;
    TCNT2 = 0;
    OCR2A = PWM_TOP;
    OCR2B = PWM_COMPARE;
    TIFR2 = TIMER_OVERFLOW;
    TCCR2A = PWM_MODE_A;
    TCCR2B = PWM_MODE_B;

    for (i = 0; i < count; ++i) {
        cycles = pulses[i];
        TCCR2A = PWM_MODE_A | ((i & 1) ? 0U : OC2B_PWM);
        while (cycles--) {
            while (!(TIFR2 & TIMER_OVERFLOW)) {}
            TIFR2 = TIMER_OVERFLOW;
        }
    }

    TCCR2A = 0;
    TCCR2B = 0;
    OCR2A = compare_a;
    OCR2B = compare_b;
    TCNT2 = counter;
    TIFR2 = 7U;
    TCCR2A = mode_a;
    TCCR2B = mode_b;
    return 0;
}

int clirnecsend(int low, int high, int command, int extended)
{
    struct crisp_ir_nec_frame frame;
    unsigned int pulses[CRISP_IR_NEC_PULSES];
    int count;
    if (low < 0 || low > 255 || high < 0 || high > 255 ||
        command < 0 || command > 255 || extended < 0 || extended > 1) return -1;
    frame.address = (unsigned int)low | ((unsigned int)high << 8);
    frame.command = (unsigned char)command;
    frame.extended = (unsigned char)extended;
    count = crisp_ir_nec_encode(&frame, pulses, CRISP_IR_NEC_PULSES);
    return count < 0 ? count : send_pulses(pulses, count);
}

int clirnecsendrepeat(void)
{
    unsigned int pulses[CRISP_IR_NEC_REPEAT_PULSES];
    const int count = crisp_ir_nec_encode_repeat(pulses, CRISP_IR_NEC_REPEAT_PULSES);
    return send_pulses(pulses, count);
}
#endif
