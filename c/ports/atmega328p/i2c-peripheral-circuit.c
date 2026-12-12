/* SPDX-License-Identifier: MIT */
#include "i2c-pins.h"
#include "../../core/i2c-peripheral-circuit.h"

int crisp_atmega328p_circuit_init(void)
{
    lcd_ready = rtc_ready = 0;
    return bind_i2c(&bus, &bytes);
}

int crisp_atmega328p_console_put(int octet)
{
    char byte = (char)octet;
    return crisp_lcd_console_write(&byte, 1);
}
