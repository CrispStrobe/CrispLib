/* SPDX-License-Identifier: MIT */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

extern int crisp_lcd_console_write(const char *, int);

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
    if (file == stdout && crisp_lcd_console_write(text, (int)strlen(text)))
        return 0;
    return fputs(text, file);
}

int crisp_logo_fputc(int octet, FILE *file)
{
    char byte = (char)octet;
    if (file == stdout && crisp_lcd_console_write(&byte, 1))
        return (unsigned char)byte;
    return fputc(octet, file);
}

#ifdef CRISP_LCD20_EXAMPLE
void clreport(int status)
{
    puts(status ? "LCD ERROR" : "LCD OK");
    exit(status);
}
#endif
