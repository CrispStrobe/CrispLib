/* SPDX-License-Identifier: MIT */
#include <crisp/w65c22_i2c.h>

#define SCL 14
#define SDA 15
#ifdef CRISP_LCD20_EXAMPLE
#define clcircuit peripheral_service
#endif
#include "../../core/i2c-peripheral-circuit.h"
#ifdef CRISP_LCD20_EXAMPLE
#undef clcircuit
#endif

int crisp_w65c22_i2c_circuit_init(void)
{
    lcd_ready = rtc_ready = 0;
    return crisp_w65c22_i2c_bind(&bus, &bytes);
}

#ifdef CRISP_LCD20_EXAMPLE
int clcircuit(int service, int a, int b, int c, int d)
{
    if (!bus.exchange) {
        int status = crisp_w65c22_i2c_circuit_init();
        if (status)
            return status;
    }
    return peripheral_service(service, a, b, c, d);
}
#endif
