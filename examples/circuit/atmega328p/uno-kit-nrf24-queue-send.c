/* SPDX-License-Identifier: MIT */
#include <crisp/uno_kit_language.h>
#include <crisp/uno_kit_nrf24.h>

int main(void)
{
    int status, value, attempt, polls;
    status = clnrf24begin(76);
    if (!status) status = clnrf24autoack(1, 5, 4000);
    for (value = 14; value <= 16 && !status; ++value) {
        status = clnrf24write(0, value);
        if (!status) status = clnrf24queue(1, 0);
    }
    if (status) {
        clkitprint(status);
        clkitput('\n');
        return status;
    }
    clkitprint(clnrf24queue(1, 0)); /* Hardware FIFO already holds three. */
    clkitput('\n');

    for (attempt = 0; attempt < 2; ++attempt) {
        status = clnrf24starttx();
        for (polls = 0; !status && polls < 100; ++polls) {
            clkitwait(1);
            status = clnrf24txstatus();
        }
        clkitprint(status);
        clkitput('\n');
        if (status != -4) break;
        clkitwait(80);
    }
    if (status != 1) clnrf24aborttx();
    return status == 1 ? 0 : 1;
}
