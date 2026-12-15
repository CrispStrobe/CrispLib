/* SPDX-License-Identifier: MIT */
#include <crisp/circuit.h>
#include <crisp/uno_kit_infrared_tx.h>
#include <crisp/uno_kit_language.h>

int clcircuit(int service, int a, int b, int c, int d)
{
    switch (service) {
    case 145: return clirnecsend(a, b, c, d);
    case 146: return a || b || c || d ? -1 : clirnecsendrepeat();
    case 147: return b || c || d ? -1 : clkitwait(a);
    case 148:
        if (b || c || d) return -1;
        clkitprint(a);
        return clkitput('\n');
    default: return -1;
    }
}
