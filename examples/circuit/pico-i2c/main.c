/* SPDX-License-Identifier: MIT */
#include <crisp/rp2040_i2c.h>
#include <pico/stdlib.h>
#include <stdio.h>

extern int crisp_i2c_program(void);

int main(void)
{
    stdio_init_all();
    if (crisp_rp2040_i2c_circuit_init(5, 4)) {
        puts("I2C INIT ERROR");
        return 1;
    }
    return crisp_i2c_program();
}
