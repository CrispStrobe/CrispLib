/* SPDX-License-Identifier: MIT */
#include <crisp/circuit.h>
#include <crisp/uno_kit_language.h>
#include <crisp/uno_kit_max7219.h>

/* Standalone Logo firmware services 110 through 118. */
int clcircuit(int service, int a, int b, int c, int d)
{
    if ((service != 117 && d) || (service < 115 && c) ||
        (service > 117 && (b || c))) return -1;
    switch (service) {
    case 110: return clmax7219begin(a, b);
    case 111: return a || b ? -1 : clmax7219devices();
    case 112: return clmax7219brightness(a, b);
    case 113: return clmax7219sleep(a, b);
    case 114: return b ? -1 : clmax7219clear(a);
    case 115: return clmax7219row(a, b, c);
    case 116: return clmax7219column(a, b, c);
    case 117: return clmax7219pixel(a, b, c, d);
    case 118:
        clkitprint(a);
        return clkitput('\n');
    default: return -1;
    }
}
