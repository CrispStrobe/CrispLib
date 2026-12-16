/* SPDX-License-Identifier: MIT */
#include <crisp/uno_kit_language.h>
#include <crisp/uno_kit_nrf24.h>

static int drain(void)
{
    int status, remaining;
    status = clnrf24starttx();
    for (remaining = 100; remaining && !status; --remaining) {
        clkitwait(1);
        status = clnrf24txstatus();
    }
    if (status == 1) return 0;
    clnrf24aborttx();
    return status ? status : -3;
}

int main(void)
{
    int status, i, remaining;
    status = clnrf24begin(42);
    if (!status) status = clnrf24addresswidth(4);
    if (!status) status = clnrf24radio(2000, 1, 16);
    if (!status) status = clnrf24autoack(1, 3, 750);
    if (!status) status = clnrf24networkack(7, 7, 1, 1);

    /* Open our return address on pipe 2. Pipe 1 supplies its prefix. */
    if (!status) status = clnrf24closepipe(0);
    if (!status) status = clnrf24openpipe(1);
    if (!status) status = clnrf24addressbyte(0, 80);
    if (!status) status = clnrf24openpipe(2);
    if (!status) status = clnrf24addressbyte(0, 66);
    if (!status) status = clnrf24opentx();
    for (i = 0; i < 2 && !status; ++i) {
        clnrf24write(0, 14 + i);
        status = clnrf24queue(1, i);
    }
    if (!status) status = drain();
    if (!status && (clnrf24poll() != 1 || clnrf24length() != 3)) status = -8;
    if (!status) {
        for (i = 0; i < 3; ++i) {
            if (i) clkitput(' ');
            clkitprint(clnrf24byte(i));
        }
        clkitput('\n');
        clnrf24addressbyte(0, 19);
        status = clnrf24opentx();
    }
    if (!status) status = clnrf24send(16);
    if (!status) status = clnrf24listen(1);
    if (status) {
        clkitprint(status);
        clkitput('\n');
        return status;
    }
    for (i = 0, remaining = 200; i < 2 && remaining > 0; --remaining) {
        status = clnrf24poll();
        if (status < 0) break;
        if (status == 1) {
            clkitprint(clnrf24pipe());
            clkitput(' ');
            clkitprint(clnrf24byte(0));
            clkitput('\n');
            ++i;
        }
        clkitwait(1);
    }
    clnrf24listen(0);
    if (i == 2) return 0;
    clkitprint(status < 0 ? status : -3);
    clkitput('\n');
    return 1;
}
