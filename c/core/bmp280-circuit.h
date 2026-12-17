/* SPDX-License-Identifier: MIT */
/* Native BMP280 services. Ports supply SCL/SDA and bind the I²C bus. */
#define CRISP_MEASURE_BMP280
#include <crisp/circuit_measurements.h>
#include <crisp/circuit.h>
#include <crisp/circuit_devices.h>

#ifndef CRISP_BMP280_EXTERNAL_BUS
static struct crisp_i2c_bus bus;
static struct crisp_i2c_byte_bus bytes;
#endif
static struct crisp_bmp280_sample sample;
static int sample_valid;

int clcircuit(int service, int a, int b, int c, int d)
{
    int status;
    switch (service) {
    case CL_CIRCUIT_WAIT:
        return !bus.delay_ms || a < 0 || b || c || d ? -1 : bus.delay_ms(bus.context, a);
    case CL_CIRCUIT_BMP_VALUE:
        return a || b || c || d ? CRISP_MEASUREMENT_UNAVAILABLE :
            crisp_bmp280_temperature(sample.centidegrees, sample_valid);
    case CL_CIRCUIT_BMP_FIELD:
        if (!sample_valid || (a != 0 && a != 1) || b || c || d) return -1;
        return a ? (int)sample.decapascals : sample.centidegrees + 4000;
    case CL_CIRCUIT_BMP_START:
    case CL_CIRCUIT_BMP_READ:
        sample_valid = 0;
        if (a != SCL || b != SDA || d) return -1;
        if (service == CL_CIRCUIT_BMP_START) return crisp_bmp280_start(&bus, c);
        status = crisp_bmp280_read(&bus, c, &sample);
        sample_valid = status == 0;
        return status;
    default:
        return -1;
    }
}
