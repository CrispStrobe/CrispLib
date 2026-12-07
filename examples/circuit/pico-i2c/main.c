/* SPDX-License-Identifier: MIT */
#include <crisp/rp2040_i2c.h>
#include <crisp/rp2040_circuit.h>
#include <pico/stdlib.h>
#include <stdio.h>

extern int crisp_i2c_program(void);

int main(void)
{
    stdio_init_all();
#if CRISP_CIRCUIT_GPIO_ONLY
    if (crisp_rp2040_circuit_init()) {
        puts("GPIO INIT ERROR");
#else
    if (crisp_rp2040_i2c_circuit_init(5, 4)) {
        puts("I2C INIT ERROR");
#endif
        return 1;
    }
    return crisp_i2c_program();
}
