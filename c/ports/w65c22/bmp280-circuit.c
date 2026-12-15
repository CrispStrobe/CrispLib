/* SPDX-License-Identifier: MIT */
#include <crisp/w65c22_i2c.h>

#define SCL 14
#define SDA 15
#define clcircuit bmp_service
#include "../../core/bmp280-circuit.h"
#undef clcircuit

int crisp_w65c22_i2c_circuit_init(void)
{
    sample_valid = 0;
    return crisp_w65c22_i2c_bind(&bus, &bytes);
}

int clcircuit(int service, int a, int b, int c, int d)
{
    if (!bus.exchange) {
        int status = crisp_w65c22_i2c_circuit_init();
        if (status)
            return status;
    }
    return bmp_service(service, a, b, c, d);
}
