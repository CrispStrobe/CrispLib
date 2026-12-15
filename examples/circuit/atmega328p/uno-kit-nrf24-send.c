/* SPDX-License-Identifier: MIT */
#include <crisp/uno_kit_language.h>
#include <crisp/uno_kit_nrf24.h>

int main(void)
{
    int status = clnrf24begin(76);
    if (!status) status = clnrf24autoack(1, 5, 4000);
    if (status) {
        clkitprint(status);
        clkitput('\n');
        return 1;
    }
    for (;;) {
        status = clnrf24send(14);
        clkitprint(status ? status : 14);
        clkitput('\n');
        clkitwait(100);
    }
}
