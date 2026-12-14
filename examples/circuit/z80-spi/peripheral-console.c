/* SPDX-License-Identifier: MIT */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#ifdef CRISP_OLED_TEXT_EXAMPLE
extern int crisp_oled_console_write(const char *, int);
#define display_console_write crisp_oled_console_write
#else
extern int crisp_lcd_console_write(const char *, int);
#define display_console_write crisp_lcd_console_write
#endif

void i2cok(void)
{
    puts("I2C OK");
}

void i2cheld(void)
{
    puts("I2C HELD");
}

void i2cerror(void)
{
    puts("I2C ERROR");
}

/* Compact Logo sends word text and line endings through these stdio calls.
 * Only redirect stdout inside a capture. Compiler diagnostics stay on stderr. */
int crisp_logo_fputs(const char *text, FILE *file)
{
    if (file == stdout && display_console_write(text, (int)strlen(text)))
        return 0;
    return fputs(text, file);
}

int crisp_logo_fputc(int octet, FILE *file)
{
    char byte = (char)octet;
    if (file == stdout && display_console_write(&byte, 1))
        return (unsigned char)byte;
    return fputc(octet, file);
}

#if defined(CRISP_LCD20_EXAMPLE) || defined(CRISP_OLED_TEXT_EXAMPLE)
void clreport(int status)
{
#ifdef CRISP_OLED_TEXT_EXAMPLE
    puts(status ? "OLED ERROR" : "OLED OK");
#else
    puts(status ? "LCD ERROR" : "LCD OK");
#endif
    exit(status);
}
#endif
