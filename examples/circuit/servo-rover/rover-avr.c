/* SPDX-License-Identifier: MIT */
/* Arduino Uno R3, classic Nano and Mega 2560 at 16 MHz. */
#define REG8(address) (*(volatile unsigned char *)(address))
#define LEFT_STOP 1500u
#define RIGHT_STOP 1500u
#if defined(__AVR_ATmega2560__)
#define SERVO_OUTPUTS 0x60u /* OC1A on PB5 (D11), OC1B on PB6 (D12). */
#else
#define SERVO_OUTPUTS 0x06u /* OC1A on PB1 (D9), OC1B on PB2 (D10). */
#endif

static void timer1_write(unsigned int address, unsigned int value)
{
    /* Timer1 latches the high byte until the low byte is written. */
    REG8(address + 1u) = (unsigned char)(value >> 8);
    REG8(address) = (unsigned char)value;
}

static void drive(unsigned int left_us, unsigned int right_us, unsigned int frames)
{
    timer1_write(0x88u, left_us * 2u);  /* OCR1A */
    timer1_write(0x8au, right_us * 2u); /* OCR1B */
    REG8(0x36u) = 1u; /* Clear TOV1 by writing one. */
    /* Skip the first boundary, when the buffered compare values take effect. */
    do {
        while (!(REG8(0x36u) & 1u)) {}
        REG8(0x36u) = 1u;
    } while (frames--);
}

int main(void)
{
    unsigned int side;
    REG8(0x81u) = 0u; /* Stop Timer1 while configuring it. */
    REG8(0x80u) = 0u;
    timer1_write(0x84u, 0u);
    timer1_write(0x86u, 39999u); /* ICR1. 20 ms at 16 MHz / 8. */
    timer1_write(0x88u, LEFT_STOP * 2u);
    timer1_write(0x8au, RIGHT_STOP * 2u);
    REG8(0x25u) &= (unsigned char)~SERVO_OUTPUTS; /* PORTB, keep both pins low at startup. */
    REG8(0x24u) |= SERVO_OUTPUTS; /* DDRB */
    REG8(0x80u) = 0xa2u; /* Fast PWM mode 14, non-inverting on both channels. */
    REG8(0x81u) = 0x1au; /* Mode 14, prescaler 8. */
    drive(LEFT_STOP, RIGHT_STOP, 25u);
    for (side = 0; side < 4; ++side) {
        drive(LEFT_STOP + 200u, RIGHT_STOP - 200u, 50u);
        drive(LEFT_STOP, RIGHT_STOP, 10u);
        drive(LEFT_STOP + 150u, RIGHT_STOP + 150u, 25u);
        drive(LEFT_STOP, RIGHT_STOP, 10u);
    }
    /* Keep generating the calibrated stop signal. */
    for (;;) {}
}
