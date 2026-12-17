/* SPDX-License-Identifier: MIT */
/* Shared by the five sensors in the STC89 workbench. Keep one raw frame
 * and at most one valid snapshot, rather than one buffer per sensor. */
#include <crisp/i2c_sensors.h>

static unsigned char sample[14];
static unsigned char sensor;

static int read_register(int address, unsigned char reg, unsigned char offset, unsigned char count)
{
    return crisp_stc89_i2c_exchange(address, &reg, 1, sample + offset, count);
}

static int setup_sensor(unsigned char kind, unsigned char address)
{
    static const unsigned char commands[][2] = {
        {0x80, 1}, {0x81, 0xc0}, {0x8f, 0}, {0x80, 3},
        {0x6b, 1}, {0x1b, 0}, {0x1c, 0}
    };
    static const unsigned char light[3] = {0, 0, 0};
    unsigned char color, i, limit;
    int status;
    if (kind == CRISP_SENSOR_INA219)
        return read_register(address, 0, 0, 2);
    if (kind == CRISP_SENSOR_VEML7700) {
        status = crisp_stc89_i2c_exchange(address, light, sizeof(light), 0, 0);
        return status ? status : wait_ms(110);
    }
    if (kind == CRISP_SENSOR_SGP30)
        return CRISP_SENSOR_INVALID;
    color = kind == CRISP_SENSOR_TCS34725;
    status = read_register(address, color ? 0x92 : 0x75, 0, 1);
    if (status) return status;
    if (sample[0] != (color ? 0x44 : 0x68)) return CRISP_SENSOR_WRONG_ID;
    limit = color ? 4 : 7;
    for (i = color ? 0 : 4; i < limit; ++i) {
        status = crisp_stc89_i2c_exchange(address, commands[i], 2, 0, 0);
        if (status) return status;
        if (i == 0 && (status = wait_ms(3)) != 0) return status;
    }
    return wait_ms(color ? 180 : 100);
}

static unsigned char sensor_crc(const unsigned char *data)
{
    unsigned char state = 0xff;
    unsigned char index, bit;
    for (index = 0; index < 2; ++index) {
        state ^= data[index];
        for (bit = 0; bit < 8; ++bit)
            state = (unsigned char)((state << 1) ^ ((state & 128) ? 0x31 : 0));
    }
    return state;
}

static int read_sensor(unsigned char kind, unsigned char address)
{
    static const unsigned char gas[2] = {0x20, 0x50};
    unsigned char reg;
    int status;
    switch (kind) {
    case CRISP_SENSOR_TCS34725:
        status = read_register(address, 0x93, 0, 1);
        if (status) return status;
        if (!(sample[0] & 1)) return CRISP_SENSOR_NOT_READY;
        return read_register(address, 0xb4, 0, 8);
    case CRISP_SENSOR_MPU6050:
        return read_register(address, 0x3b, 0, 14);
    case CRISP_SENSOR_INA219:
    case CRISP_SENSOR_VEML7700:
        reg = kind == CRISP_SENSOR_INA219 ? 1 : 4;
        status = read_register(address, reg, 0, 2);
        return status ? status : read_register(address, reg + 1, 2, 2);
    case CRISP_SENSOR_SGP30:
        status = crisp_stc89_i2c_exchange(address, gas, sizeof(gas), 0, 0);
        if (!status) status = wait_ms(25);
        if (!status) status = crisp_stc89_i2c_exchange(address, 0, 0, sample, 6);
        if (!status && (sensor_crc(sample) != sample[2] || sensor_crc(sample + 3) != sample[5]))
            return CRISP_SENSOR_BAD_CRC;
        return status;
    }
    return CRISP_SENSOR_INVALID;
}

#define CRISP_MEASURE_INA219
#define CRISP_MEASURE_SENSOR
#include <crisp/circuit_measurements.h>

int clcircuit(int service, int a, int b, int c, int d)
{
    static const unsigned char fields[] = {0, 4, 2, 7, 2, 2};
    static const unsigned char first_address[] = {0, 0x29, 0x40, 0x68, 0x10, 0x58};
    static const unsigned char last_address[] = {0, 0x29, 0x4f, 0x69, 0x10, 0x58};
    int status;
    switch (service) {
    case CL_CIRCUIT_INA219_VALUE:
        if (sensor != CRISP_SENSOR_INA219 || c || d) return a == 0 ? -1 : CRISP_MEASUREMENT_UNAVAILABLE;
        return crisp_ina219_convert(sample[0] * 256U + sample[1],
            sample[2] * 256U + sample[3], a, b);
    case CL_CIRCUIT_SENSOR_VALUE:
        if (!sensor || a != sensor || b < 0 || b >= fields[sensor] || d)
            return a == CRISP_SENSOR_MPU6050 ? CRISP_MEASUREMENT_UNAVAILABLE : -1;
        if (a == CRISP_SENSOR_MPU6050)
            return crisp_sensor_convert(a, b, c, sample[2 * b] * 256U + sample[2 * b + 1]);
        return crisp_sensor_convert(a, b, c, sample[2 * b + 1] * 256U + sample[2 * b]);
    case CL_CIRCUIT_SENSOR_BYTE:
        if (!sensor || a < 0 || a >= fields[sensor] || b < 0 || b > 1 || c || d)
            return CRISP_SENSOR_INVALID;
        if (sensor == CRISP_SENSOR_SGP30)
            return sample[a * 3 + 1 - b];
        if (sensor == CRISP_SENSOR_INA219 || sensor == CRISP_SENSOR_MPU6050)
            b = 1 - b;
        return sample[a * 2 + b];
    case CL_CIRCUIT_SENSOR_INIT:
    case CL_CIRCUIT_SENSOR_READ:
        sensor = 0;
        if (a != SCL * 128 + SDA || d || c < 1 || c > 5 || b < first_address[c] || b > last_address[c])
            return CRISP_SENSOR_INVALID;
        if (service == CL_CIRCUIT_SENSOR_INIT)
            return setup_sensor(c, b);
        status = read_sensor(c, b);
        if (!status) sensor = (unsigned char)c;
        return status;
    }
    return CRISP_SENSOR_INVALID;
}
