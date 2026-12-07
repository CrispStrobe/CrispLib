/* SPDX-License-Identifier: MIT */
#include <crisp/w65c22_i2c.h>

extern int crisp_i2c_program(void);

int main(void)
{
    if (crisp_w65c22_i2c_circuit_init())
        return 1;
    return crisp_i2c_program();
}
