/* SPDX-License-Identifier: MIT */
#include <crisp/uno_kit_language.h>
#include <crisp/uno_kit_nrf24.h>

int main(void)
{
    int status;
    status = clnrf24begin(42);
    if (!status) status = clnrf24addresswidth(4);
    if (!status) status = clnrf24radio(2000, 1, 16);
    if (!status) status = clnrf24autoack(1, 3, 750);
    if (!status) status = clnrf24networkack(1, 1, 1, 1);
    /* Both destinations share address bytes 1..3 from the default address. */
    if (!status) status = clnrf24addressbyte(0, 66);
    if (!status) status = clnrf24opentx();
    if (!status) status = clnrf24send(14);
    if (!status && (clnrf24poll() != 1 || clnrf24pipe() != 0 ||
            clnrf24length() != 3 || clnrf24byte(0) != 42 ||
            clnrf24byte(1) != 43 || clnrf24byte(2) != 44)) status = -8;
    if (!status) {
        clkitprint(42);
        clkitput(' ');
        clkitprint(43);
        clkitput(' ');
        clkitprint(44);
        clkitput('\n');
        status = clnrf24write(0, 15);
    }
    if (!status) status = clnrf24transmitnoack(1);
    if (!status) {
        clkitprint(15);
        clkitput('\n');
        status = clnrf24addressbyte(0, 19);
    }
    if (!status) status = clnrf24opentx();
    if (!status) status = clnrf24write(0, 16);
    if (!status) status = clnrf24write(1, 17);
    if (!status) status = clnrf24transmitbytes(2);
    clkitprint(status ? status : 2);
    clkitput('\n');
    return status;
}
