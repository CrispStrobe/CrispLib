/* SPDX-License-Identifier: MIT */
#include "i2c-pins.h"
#include "../../core/bmp280-circuit.h"

int crisp_microbit_i2c_init(void)
{
    return bind_i2c(&bus, &bytes);
}
