/* SPDX-License-Identifier: MIT */
#include <crisp/circuit_devices.h>
#ifdef CRISP_I2C_AS5600_ONLY
#define CRISP_MEASURE_ANGLE
#include <crisp/circuit_measurements.h>
#endif

static int exchange(void *context, int address, const unsigned char *output,
    int write_count, unsigned char *input, int read_count)
{
    (void)context;
    return crisp_stc89_i2c_exchange(address, output, write_count, input, read_count);
}

#ifdef CRISP_I2C_BH1750_ONLY
#define CRISP_MEASURE_LIGHT
#include <crisp/circuit_measurements.h>

static int delay_ms(void *context, int milliseconds)
{
    (void)context;
    return wait_ms(milliseconds);
}

static const struct crisp_i2c_bus bus = {0, exchange, delay_ms};
static unsigned lux;
static unsigned char lux_ready;
#else
static const struct crisp_i2c_bus bus = {0, exchange, 0};
#endif

int clcircuit(int service, int a, int b, int c, int d)
{
#ifdef CRISP_I2C_BH1750_ONLY
    int status;
#endif
    if (service == CL_CIRCUIT_WAIT)
        return a < 0 || b || c || d ? -1 : wait_ms(a);
#ifdef CRISP_I2C_BH1750_ONLY
    if (service == CL_CIRCUIT_LIGHT_LUX_PART)
        return crisp_circuit_lux_part(lux, lux_ready, a, b, c, d);
    if (service == CL_CIRCUIT_LIGHT_BYTE) {
        if (!lux_ready || a < 0 || a > 1 || b || c || d) return -1;
        return (int)(a ? lux >> 8 : lux & 255U);
    }
    if (service == CL_CIRCUIT_LIGHT_START || service == CL_CIRCUIT_LIGHT_READ)
        lux_ready = 0;
    if (a != SCL || b != SDA || d) return -1;
    if (service == CL_CIRCUIT_LIGHT_START) return crisp_bh1750_start(&bus, c);
    if (service == CL_CIRCUIT_LIGHT_READ) {
        status = crisp_bh1750_lux(&bus, c, &lux);
        lux_ready = status == 0;
        return status;
    }
#elif defined(CRISP_I2C_AS5600_ONLY)
    if (service == CL_CIRCUIT_ANGLE_VALUE && a == SCL && b == SDA)
        return crisp_angle_value(&bus, c, d);
    if (service == CL_CIRCUIT_ANGLE_READ && a == SCL && b == SDA && !d)
        return crisp_as5600_read(&bus, c);
#else
    if (service == CL_CIRCUIT_OLED_INIT && a == SCL && b == SDA && !d)
        return crisp_ssd1306_init(&bus, c);
    if (service == CL_CIRCUIT_OLED_PUT && a == SCL * 128 + SDA && (b == 0x3c || b == 0x3d) &&
        c >= 0 && c < 1024 && d >= 0 && d <= 255) {
        /* Keep the page write in the dispatch frame. The generic span
         * path nests a seek underneath ACK BASIC's seven-pointer call. */
        static unsigned char frame[2];
        unsigned char step;
        int status;
        for (step = 0; step < 4; ++step) {
            frame[0] = 0;
            switch (step) {
            case 0: frame[1] = (unsigned char)(0xb0 + c / 128); break;
            case 1: frame[1] = (unsigned char)(c & 15); break;
            case 2: frame[1] = (unsigned char)(0x10 + (c & 127) / 16); break;
            default:
                frame[0] = 0x40;
                frame[1] = (unsigned char)d;
                break;
            }
            status = crisp_stc89_i2c_exchange(b, frame, 2, 0, 0);
            if (status) return status;
        }
        return 0;
    }
#endif
    return -1;
}
