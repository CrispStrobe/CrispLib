/* SPDX-License-Identifier: MIT */
#include <8052.h>
#include <stdio.h>

unsigned char _sdcc_external_startup(void)
{
    /* 22.1184 MHz, 12T, 9600 baud, Timer 1 mode 2. */
    SCON = 0x50;
    PCON &= 0x7f;
    TMOD = (TMOD & 0x0f) | 0x20;
    TH1 = 0xfa;
    TL1 = 0xfa;
    TR1 = 1;
    TI = 1;
    return 0;
}

int putchar(int value)
{
    while (!TI) {}
    TI = 0;
    SBUF = (unsigned char)value;
    return value;
}
