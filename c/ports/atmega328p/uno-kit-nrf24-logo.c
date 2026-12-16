/* SPDX-License-Identifier: MIT */
#include <crisp/circuit.h>
#include <crisp/uno_kit_language.h>
#include <crisp/uno_kit_nrf24.h>

/* Standalone radio profile for the compact Logo runtime. */
int clcircuit(int service, int a, int b, int c, int d)
{
    if (service == 154) return clnrf24networkack(a, b, c, d);
    if (d || (c && service != 136 && service != 144 && service != 153) ||
            (b && service != 136 && service != 144 && service != 150 &&
                  service != 153 && service != 155 && service != 157 && service != 161 && service != 162))
        return -1;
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
    case 149: return clnrf24addresswidth(a);
    case 150: return clnrf24addressbyte(a, b);
    case 151: return clnrf24openpipe(a);
    case 152: return clnrf24closepipe(a);
    case 153: return clnrf24radio(a, b, c);
    case 155: return clnrf24writeack(a, b);
    case 156: return a ? -1 : clnrf24pipe();
    case 157: return clnrf24write(a, b);
    case 158: return clnrf24transmitnoack(a);
    case 159: return a ? -1 : clnrf24opentx();
    case 160: return clnrf24transmitbytes(a);
    case 161:
        clkitprint(a);
        clkitput(' ');
        clkitprint(b);
        return clkitput('\n');
    case 162: return clnrf24queue(a, b);
    case 163: return a ? -1 : clnrf24starttx();
    case 164: return a ? -1 : clnrf24txstatus();
    case 165: return a ? -1 : clnrf24aborttx();
    default: return -1;
    }
}
