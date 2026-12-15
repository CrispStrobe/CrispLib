/* SPDX-License-Identifier: MIT */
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
    int key, state, movement, button, previous_button;

    if (clkeypadbegin(20) != 0 || clkeypadhold(80) != 0 || clencoderbegin(4) != 0)
        return 1;

    previous_button = clencoderbutton();
    for (;;) {
        if (clkeypadscan() == 1) {
            for (key = 0; key < 16; ++key) {
                state = clkeypadstate(key);
                if (state == 2)
                    report('K', clkeypadchar(key));
                else if (state == 4)
                    report('H', clkeypadchar(key));
            }
        }

        movement = clencoderpoll();
        if (movement == -1 || movement == 1)
            report('E', clencoderposition());

        button = clencoderbutton();
        if (button >= 0 && button != previous_button) {
            report('S', button);
            previous_button = button;
        }
    }
}
