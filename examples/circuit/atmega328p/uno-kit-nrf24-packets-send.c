/* SPDX-License-Identifier: MIT */
#include <crisp/uno_kit_language.h>
#include <crisp/uno_kit_nrf24.h>

int main(void)
{
    int size = 1;
    int index;
    int status = clnrf24begin(76);
    if (!status) status = clnrf24autoack(1, 5, 4000);
    if (!status) status = clnrf24dynamic(1);
    if (status) {
        clkitprint(status);
        clkitput('\n');
        return 1;
    }
    for (;;) {
        for (index = 0; index < size; ++index)
            clnrf24write(index, size == 1 ? 14 : 71 + index);
        status = clnrf24transmitbytes(size);
        clkitprint(status ? status : size);
        if (!status) size = 33 - size;
        clkitput('\n');
        clkitwait(100);
    }
}
