/* SPDX-License-Identifier: MIT */
#include <crisp/uno_kit_language.h>
#include <crisp/uno_kit_sound.h>

int main(void)
{
    int status, event;
    status = clsoundbegin(0, 3, 1);
    if (!status) status = clsoundwindow(16, 64, 16);
    while (!status) {
        event = clsoundpoll();
        if (event < 0) status = event;
        if (event > 0) {
            clkitprint(event);
            clkitput(' ');
            clkitprint(clsoundpeak());
            clkitput(' ');
            clkitprint(clsoundactive());
            clkitput(' ');
            clkitprint(clsoundcomparator());
            clkitput('\n');
        }
    }
    clkitprint(status);
    clkitput('\n');
    return 1;
}
