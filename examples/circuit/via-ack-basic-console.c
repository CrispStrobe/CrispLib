/* SPDX-License-Identifier: MIT */
/* Integer console subset for ACK BASIC on the G-Pascal memory map. */
#include <setjmp.h>
#include <stdlib.h>

typedef struct {
    char *value;
    int references;
    int length;
} AckBasicString;

extern void putc_raw(int c);
jmp_buf trpbuf;
int _errsym, _erlsym;

void _nl(void)
{
    putc_raw('\n');
}

void _prstr(const AckBasicString *s)
{
    const char *text = s ? s->value : "<null>";
    while (*text)
        putc_raw(*text++);
}
void _prinum(int n)
{
    char digits[5];
    unsigned value = n;
    unsigned count = 0;
    putc_raw(' ');
    if (n < 0) {
        putc_raw('-');
        value = 0U - value;
    }
    do {
        digits[count++] = '0' + value % 10;
        value /= 10;
    } while (value);
    while (count)
        putc_raw(digits[--count]);
    putc_raw(' ');
}
/* The board has no signal ABI. ACK machine faults use the ROM trap handler. */
void _ini_trp(void)
{
}

void error(int n)
{
    const char *prefix = "BASIC ERROR";
    while (*prefix)
        putc_raw(*prefix++);
    _prinum(n);
    _nl();
    exit(1);
}
void _setchan(int channel)
{
    if (channel != -1)
        error(27);
}
