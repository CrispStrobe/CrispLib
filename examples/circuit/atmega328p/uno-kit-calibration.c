/* SPDX-License-Identifier: MIT */
#include <crisp/uno_kit_analog.h>
#include <crisp/uno_kit_language.h>

/* Keep these readings in memory across calls on the ACK AVR backend. */
static volatile int light, water, lux, depth;

static void pair(int first, int second)
{
    clkitprint(first);
    clkitput(' ');
    clkitprint(second);
    clkitput('\n');
}

int main(void)
{
    int status;
    status = clanalogbegin();
    /* Replace the fixture's ADC and reference pairs with measured points. */
    if (!status) status = cllightcalibrate(100, 0, 300, 100, 700, 1100);
    if (!status) status = clwatercalibrate(80, 0, 210, 20, 440, 40);
    while (!status) {
        light = clanalogread(0);
        water = clanalogread(1);
        if (light < 0 || water < 0) {
            status = light < 0 ? light : water;
        } else {
            pair(light, water);
            lux = cllightlux(light);
            depth = clwaterdepth(water);
            pair(lux, depth);
            status = clkitwait(500);
        }
    }
    pair(-1, status);
    return 1;
}
