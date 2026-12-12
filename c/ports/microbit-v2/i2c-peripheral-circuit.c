/* SPDX-License-Identifier: MIT */
#include "i2c-pins.h"

#define CRISP_LCD20_EXAMPLE
#include "../../core/i2c-peripheral-circuit.h"

int crisp_microbit_i2c_init(void)
{
    lcd_ready = rtc_ready = 0;
    return bind_i2c(&bus, &bytes);
}
