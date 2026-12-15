/* SPDX-License-Identifier: MIT */

extern void putc_raw(int);

void via_bus_report(int status)
{
    const char *text = status ? "BUS ERROR\n" : "BUS OK\n";
    while (*text)
        putc_raw(*text++);
}
