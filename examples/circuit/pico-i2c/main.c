/* SPDX-License-Identifier: MIT */
#include <crisp/rp2040_i2c.h>
#include <crisp/rp2040_circuit.h>
#include <pico/stdlib.h>
#include <stdio.h>

extern int crisp_i2c_program(void);

static int run_program(void)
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

int main(void)
{
    int result = run_program();
#ifdef CRISP_RP2350_SDK
    /* Keep the native debugger attached after the program reports its result. */
    (void)result;
    for (;;)
        tight_loop_contents();
#else
    return result;
#endif
}
