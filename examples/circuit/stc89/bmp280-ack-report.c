/* SPDX-License-Identifier: MIT */
#include <stc89.h>

/* Keep sample reporting on the polled UART inside the 8 KiB image. */
void clbreport(const int *result)
{
    const char *text = *result ? "SENSOR ERROR\n" : "SENSOR OK\n";
    while (*text) {
        while (!GETB(TI))
            ;
        CLRB(TI);
        SBUF = (unsigned char)*text++;
    }
}
