/* SPDX-License-Identifier: MIT */
#include <crisp/circuit.h>
#include <crisp/uno_kit_controls.h>
#include <crisp/uno_kit_language.h>

/* This standalone Uno kit link owns services 100 through 120 only. */
int clcircuit(int service, int a, int b, int c, int d)
{
    if (c != 0 || d != 0 || (service != 109 && service != 111 && b != 0))
        return -1;

    switch (service) {
    case 100: return clkeypadbegin(a);
    case 101: return clkeypadhold(a);
    case 102: return a == 0 ? clkeypadscan() : -1;
    case 103: return clkeypadstate(a);
    case 104: return clkeypadchar(a);
    case 105: return clencoderbegin(a);
    case 106: return a == 0 ? clencoderpoll() : -2;
    case 107: return a == 0 ? clencoderposition() : -1;
    case 108: return a == 0 ? clencoderbutton() : -1;
    case 109:
        if (a != 'K' && a != 'H' && a != 'E' && a != 'S' && a != 'R')
            return -1;
        clkitput(a);
        clkitput(' ');
        clkitprint(b);
        return clkitput('\n');
    case 110: return a == 0 ? clparallellcdbegin() : -1;
    case 111: return clparallellcdcursor(a, b);
    case 112: return clparallellcdput(a);
    case 113: return a == 0 ? clparallellcdclear() : -1;
    case 114: return a == 0 ? clparallellcdhome() : -1;
    case 115: return a == 0 ? clparallellcdlefttoright() : -1;
    case 116: return a == 0 ? clparallellcdrighttoleft() : -1;
    case 117: return clparallellcdautoscroll(a);
    case 118: return clencodercapture(a);
    case 119: return clencoderreset(a);
    case 120: return clkitwait(a);
    default:
        return -1;
    }
}
