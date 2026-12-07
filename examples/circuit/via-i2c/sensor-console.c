/* SPDX-License-Identifier: MIT */
#include <stdlib.h>

extern void putc_raw(int);

void via_sensor_report(int status)
{
    const char *text = "SENSOR ERROR";
    if (status == 0)
        text = "SENSOR OK";
    else if (status >= -9 && status <= -1)
        text = "SENSOR FAULT";
    while (*text)
        putc_raw(*text++);
    if (status >= -9 && status <= -1) {
        putc_raw(' ');
        putc_raw('-');
        putc_raw('0' - status);
    }
    putc_raw('\n');
    if (status)
        exit(1);
}
