/* SPDX-License-Identifier: MIT */
#include "i2c-pins.h"
#include "../../core/oled-canvas-circuit.h"

int crisp_atmega328p_circuit_init(void)
{
    return bind_i2c(&bus, &bytes);
}

int crisp_atmega328p_console_put(int octet)
{
    char byte = (char)octet;
    return crisp_oled_console_write(&byte, 1);
}
