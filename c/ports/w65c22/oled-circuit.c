/* SPDX-License-Identifier: MIT */
#include <crisp/w65c22_i2c.h>

#define SCL 14
#define SDA 15
#define clcircuit oled_service
#include "../../core/oled-canvas-circuit.h"
#undef clcircuit

int crisp_w65c22_i2c_circuit_init(void)
{
    display.bus = 0;
    return crisp_w65c22_i2c_bind(&bus, &bytes);
}

int clcircuit(int service, int a, int b, int c, int d)
{
    if (!bus.exchange) {
        int status = crisp_w65c22_i2c_circuit_init();
        if (status)
            return status;
    }
    return oled_service(service, a, b, c, d);
}
