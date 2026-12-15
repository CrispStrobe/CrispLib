/* SPDX-License-Identifier: MIT */
/* Two matrices: D11 to DIN, D13 to CLK, D10 to LOAD. Serial at 9600. */
#include <crisp/uno_kit_language.h>
#include <crisp/uno_kit_max7219.h>

static void report(int value)
{
    clkitprint(value);
    clkitput('\n');
}

int main(void)
{
    int status;
    report(clmax7219devices());
    report(clmax7219row(0, 0, 1));
    report(clmax7219begin(9, 4));
    status = clmax7219begin(2, 4);
    report(status);
    if (status) return 1;

    report(clmax7219devices());
    report(clmax7219begin(2, 16));
    report(clmax7219devices());
    report(clmax7219row(2, 0, 128));
    report(clmax7219column(1, 8, 2));
    report(clmax7219pixel(0, 7, 0, 2));
    report(clmax7219brightness(-1, 4));
    report(clmax7219sleep(0, 2));
    report(clmax7219clear(2));
    report(clmax7219row(0, 0, 128));
    report(clmax7219row(1, 0, 8));
    report(clmax7219pixel(1, 0, 1, 1));
    report(clmax7219pixel(1, 0, 4, 0));
    report(clmax7219column(1, 7, 129));
    report(clmax7219brightness(1, 2));
    report(clmax7219sleep(1, 1));
    report(clmax7219sleep(1, 0));
    report(clmax7219clear(0));
    report(clmax7219row(0, 7, 2));
    report(clmax7219devices());
    return 0;
}
