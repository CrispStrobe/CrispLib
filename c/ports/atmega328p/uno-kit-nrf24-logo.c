/* SPDX-License-Identifier: MIT */
#include <crisp/circuit.h>
#include <crisp/uno_kit_language.h>
#include <crisp/uno_kit_nrf24.h>

/* Standalone radio profile for the compact Logo runtime. */
int clcircuit(int service, int a, int b, int c, int d)
{
    if (d || (service != 136 && service != 144 && (b || c))) return -1;
    switch (service) {
    case 135: return clnrf24begin(a);
    case 136: return clnrf24autoack(a, b, c);
    case 137: return clnrf24listen(a);
    case 138: return a ? -1 : clnrf24poll();
    case 139: return clnrf24byte(a);
    case 140: return clkitwait(a);
    case 141:
        clkitprint(a);
        return clkitput('\n');
    case 142: return clnrf24dynamic(a);
    case 143: return a ? -1 : clnrf24length();
    case 144:
        clkitprint(a);
        clkitput(' ');
        clkitprint(b);
        clkitput(' ');
        clkitprint(c);
        return clkitput('\n');
    default: return -1;
    }
}
