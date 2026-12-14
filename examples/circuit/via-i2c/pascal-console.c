/* SPDX-License-Identifier: MIT */
#include <stdlib.h>

extern void putc_raw(int);

void via_report(int code)
{
    const char *text;
    switch (code) {
    case 0: text = "I2C OK"; break;
    case 1: text = "I2C TIMEOUT"; break;
    case 2: text = "I2C HELD"; break;
    default: text = "I2C ERROR"; break;
    }
    while (*text) putc_raw(*text++);
    putc_raw('\n');
    if (code > 1) exit(code - 2);
}

/* ACK Pascal startup for this file-free, direct-console program. */
struct file;

void _ini(char *args, int file_count, struct file **files, char *main_frame)
{
    (void)args;
    (void)files;
    (void)main_frame;
    (void)file_count;
}

void _hlt(int code)
{
    exit(code);
}

#ifdef CRISP_LCD20_EXAMPLE
void clreport(int status)
{
    const char *text = status ? "LCD ERROR\n" : "LCD OK\n";
    while (*text) putc_raw(*text++);
    exit(status);
}
#endif
