/* SPDX-License-Identifier: MIT */
#include <crisp/uno_kit_infrared_tx.h>
#include <crisp/uno_kit_language.h>

int main(void)
{
    int status;
    status = clirnecsend(0, 0, 69, 0);
    if (!status) {
        clkitwait(43);
        status = clirnecsendrepeat();
    }
    if (!status) {
        clkitwait(100);
        status = clirnecsend(52, 18, 165, 1);
    }
    clkitprint(status);
    clkitput('\n');
    return status != 0;
}
