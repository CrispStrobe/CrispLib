/* SPDX-License-Identifier: MIT */
/* Encoder A/CLK D10, B/DT D11, switch D12, shared ground. */
#include <crisp/uno_kit_controls.h>
#include <crisp/uno_kit_language.h>

static void report(int kind, int value)
{
    clkitput(kind);
    clkitput(' ');
    clkitprint(value);
    clkitput('\n');
}

int main(void)
{
    int status, previous, button;
    status = clencoderbegin(4);
    if (!status) status = clencodercapture(1);
    report('R', status);
    if (status) return 1;

    previous = clencoderbutton();
    for (;;) {
        /* Capture runs while the foreground loop waits. */
        clkitwait(10);
        if (clencoderpoll()) report('E', clencoderposition());
        button = clencoderbutton();
        if (button != previous) {
            report('S', button);
            previous = button;
        }
    }
}
