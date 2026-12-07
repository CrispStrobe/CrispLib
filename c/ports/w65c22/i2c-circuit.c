/* SPDX-License-Identifier: MIT */
#include <crisp/w65c22_i2c.h>

#define SCL 14
#define SDA 15
#include "../../core/i2c-peripheral-circuit.h"

int crisp_w65c22_i2c_circuit_init(void)
{
    lcd_ready = rtc_ready = 0;
    return crisp_w65c22_i2c_bind(&bus, &bytes);
}
