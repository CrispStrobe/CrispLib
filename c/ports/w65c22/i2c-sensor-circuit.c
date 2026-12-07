/* SPDX-License-Identifier: MIT */
#include <crisp/w65c22_i2c.h>

#define SCL 14
#define SDA 15
#include "../../core/i2c-snapshot-circuit.h"

int crisp_w65c22_i2c_circuit_init(void)
{
    sample.count = 0;
    return crisp_w65c22_i2c_bind(&bus, &bytes);
}
