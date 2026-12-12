/* SPDX-License-Identifier: MIT */
#include "i2c-pins.h"
#include "../../core/i2c-snapshot-circuit.h"

int crisp_microbit_i2c_init(void)
{
    sample.count = 0;
    return bind_i2c(&bus, &bytes);
}
