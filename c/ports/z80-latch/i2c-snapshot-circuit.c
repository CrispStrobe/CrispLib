/* SPDX-License-Identifier: MIT */
#include "board.h"

#define clcircuit sensor_service
#include "../../core/i2c-snapshot-circuit.h"
#undef clcircuit

extern int crisp_z80_i2c(int address, const unsigned char *output,
    int write_count, unsigned char *input, int read_count);

static int exchange(void *context, int address, const unsigned char *output,
    int write_count, unsigned char *input, int read_count)
{
    (void)context;
    if (address < 8 || address > 119 || write_count < 0 || write_count > 129 ||
        read_count < 0 || read_count > 129 || (!write_count && !read_count) ||
        (write_count && !output) || (read_count && !input))
        return CRISP_I2C_GPIO_INVALID;
    return crisp_z80_i2c(address, output, write_count, input, read_count);
}

int clcircuit(int service, int a, int b, int c, int d)
{
    if (!bus.exchange) {
        bus.exchange = exchange;
        bus.delay_ms = wait_ms;
    }
    return sensor_service(service, a, b, c, d);
}
