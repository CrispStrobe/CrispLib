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

#ifdef CRISP_STC89_LCD20_CONSOLE
extern int crisp_stc89_lcd_putchar(int);
#elif defined(CRISP_STC89_OLED_CONSOLE)
extern int crisp_stc89_oled_putchar(int);
#endif

int putchar(int value)
{
#ifdef CRISP_STC89_LCD20_CONSOLE
    if (crisp_stc89_lcd_putchar(value))
        return value;
#elif defined(CRISP_STC89_OLED_CONSOLE)
    if (crisp_stc89_oled_putchar(value))
        return value;
#endif
    while (!TI) {}
    TI = 0;
    SBUF = (unsigned char)value;
    return value;
}
