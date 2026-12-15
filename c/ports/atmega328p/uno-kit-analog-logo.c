/* SPDX-License-Identifier: MIT */
#include <crisp/circuit.h>
#include <crisp/uno_kit_analog.h>
#include <crisp/uno_kit_language.h>
#include <crisp/uno_kit_sound.h>

static int adc0, value0, adc1, value1, pending;

static int readings(int a, int b, int c, int d, int count)
{
    clkitprint(a);
    clkitput(' ');
    clkitprint(b);
    if (count == 4) {
        clkitput(' ');
        clkitprint(c);
        clkitput(' ');
        clkitprint(d);
    }
    return clkitput('\n');
}

/* Standalone Uno analog and sound provider, services 120 through 134. */
int clcircuit(int service, int a, int b, int c, int d)
{
    if (service != 121 && service != 124 && d != 0) return -1;
    if (service != 121 && service != 124 && service != 125 &&
        service != 129 && service != 130 && c != 0) return -1;
    if (service != 120 && service != 121 && service != 124 &&
        service != 125 && service != 129 && service != 130 && b != 0) return -1;
    switch (service) {
    case 120: return readings(a, b, 0, 0, 2);
    case 121: return readings(a, b, c, d, 4);
    case 122: return a == 0 ? clanalogbegin() : -1;
    case 123: return clanalogread(a);
    case 124:
        adc0 = a;
        value0 = b;
        adc1 = c;
        value1 = d;
        pending = 1;
        return 0;
    case 125:
        if (!pending || (a != 0 && a != 1)) return -1;
        pending = 0;
        if (a == 0) return cllightcalibrate(adc0, value0, adc1, value1, b, c);
        return clwatercalibrate(adc0, value0, adc1, value1, b, c);
    case 126: return cllightlux(a);
    case 127: return clwaterdepth(a);
    case 128: return clkitwait(a);
    case 129: return clsoundbegin(a, b, c);
    case 130: return clsoundwindow(a, b, c);
    case 131: return a == 0 ? clsoundpoll() : -1;
    case 132: return a == 0 ? clsoundpeak() : -1;
    case 133: return a == 0 ? clsoundactive() : -1;
    case 134: return a == 0 ? clsoundcomparator() : -1;
    default: return -1;
    }
}
