/* SPDX-License-Identifier: MIT */
/* Fixed-size snapshots for the STC89's on-chip stack and XRAM. */
#include <crisp/i2c_sensors.h>

#define TCS34725 1
#define INA219 2
#define MPU6050 3
#define VEML7700 4
#define SGP30 5

#if CRISP_STC89_SENSOR == TCS34725
#define FIELDS 4
#define FRAME_SIZE 8
#define ID_REGISTER 0x92
#define DEVICE_ID 0x44
#elif CRISP_STC89_SENSOR == MPU6050
#define FIELDS 7
#define FRAME_SIZE 14
#define ID_REGISTER 0x75
#define DEVICE_ID 0x68
#elif CRISP_STC89_SENSOR == SGP30
#define FIELDS 2
#define FRAME_SIZE 6
#else
#define FIELDS 2
#define FRAME_SIZE 4
#endif

static unsigned char sample[FRAME_SIZE];
static unsigned char sample_valid;

static int sensor_address_valid(int address)
{
#if CRISP_STC89_SENSOR == TCS34725
    return address == 0x29;
#elif CRISP_STC89_SENSOR == INA219
    return address >= 0x40 && address <= 0x4f;
#elif CRISP_STC89_SENSOR == MPU6050
    return address == 0x68 || address == 0x69;
#elif CRISP_STC89_SENSOR == VEML7700
    return address == 0x10;
#else
    return address == 0x58;
#endif
}

#if CRISP_STC89_SENSOR == SGP30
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
#endif

#if CRISP_STC89_SENSOR == INA219
#define CRISP_MEASURE_INA219
#elif CRISP_STC89_SENSOR != SGP30
#define CRISP_MEASURE_SENSOR
#endif
#include <crisp/circuit_measurements.h>

int clcircuit(int service, int a, int b, int c, int d)
{
    int status;
    unsigned char reg;
    unsigned char offset;

    switch (service) {
    case CL_CIRCUIT_WAIT:
        return a < 0 || b || c || d ? CRISP_SENSOR_INVALID : wait_ms(a);
#if CRISP_STC89_SENSOR == INA219
    case CL_CIRCUIT_INA219_VALUE:
        if (!sample_valid || c || d) return a == 0 ? -1 : CRISP_MEASUREMENT_UNAVAILABLE;
        return crisp_ina219_convert(sample[0] * 256U + sample[1],
            sample[2] * 256U + sample[3], a, b);
#endif
#ifdef CRISP_MEASURE_SENSOR
    case CL_CIRCUIT_SENSOR_VALUE:
        if (a != CRISP_STC89_SENSOR || !sample_valid || b < 0 || b >= FIELDS || d)
            return a == CRISP_SENSOR_MPU6050 ? CRISP_MEASUREMENT_UNAVAILABLE : -1;
        if (a == CRISP_SENSOR_MPU6050)
            return crisp_sensor_convert(a, b, c, sample[2 * b] * 256U + sample[2 * b + 1]);
        return crisp_sensor_convert(a, b, c, sample[2 * b + 1] * 256U + sample[2 * b]);
#endif
    case CL_CIRCUIT_SENSOR_BYTE:
        if (!sample_valid || a < 0 || a >= FIELDS || b < 0 || b > 1 || c || d)
            return CRISP_SENSOR_INVALID;
#if CRISP_STC89_SENSOR == SGP30
        offset = (unsigned char)(a * 3 + 1 - b);
#elif CRISP_STC89_SENSOR == INA219 || CRISP_STC89_SENSOR == MPU6050
        offset = (unsigned char)(a * 2 + 1 - b);
#else
        offset = (unsigned char)(a * 2 + b);
#endif
        return sample[offset];
    case CL_CIRCUIT_SENSOR_INIT:
    case CL_CIRCUIT_SENSOR_READ:
        sample_valid = 0;
        if (a != SCL * 128 + SDA || c != CRISP_STC89_SENSOR || d || !sensor_address_valid(b))
            return CRISP_SENSOR_INVALID;
        break;
    default:
        return CRISP_SENSOR_INVALID;
    }

    if (service == CL_CIRCUIT_SENSOR_INIT) {
#if CRISP_STC89_SENSOR == TCS34725 || CRISP_STC89_SENSOR == MPU6050
#if CRISP_STC89_SENSOR == TCS34725
        static const unsigned char commands[][2] = {{0x80, 1}, {0x81, 0xc0}, {0x8f, 0}, {0x80, 3}};
#else
        static const unsigned char commands[][2] = {{0x6b, 1}, {0x1b, 0}, {0x1c, 0}};
#endif
        unsigned char i;
        reg = ID_REGISTER;
        status = crisp_stc89_i2c_exchange(b, &reg, 1, sample, 1);
        if (status) return status;
        if (sample[0] != DEVICE_ID) return CRISP_SENSOR_WRONG_ID;
        for (i = 0; i < sizeof(commands) / sizeof(commands[0]); ++i) {
            status = crisp_stc89_i2c_exchange(b, commands[i], 2, 0, 0);
            if (status) return status;
#if CRISP_STC89_SENSOR == TCS34725
            if (i == 0 && (status = wait_ms(3)) != 0) return status;
#endif
        }
#if CRISP_STC89_SENSOR == TCS34725
        return wait_ms(180);
#else
        return wait_ms(100);
#endif
#elif CRISP_STC89_SENSOR == INA219
        reg = 0;
        return crisp_stc89_i2c_exchange(b, &reg, 1, sample, 2);
#elif CRISP_STC89_SENSOR == VEML7700
        static const unsigned char config[3] = {0, 0, 0};
        status = crisp_stc89_i2c_exchange(b, config, sizeof(config), 0, 0);
        return status ? status : wait_ms(110);
#else
        return CRISP_SENSOR_INVALID;
#endif
    }

#if CRISP_STC89_SENSOR == TCS34725
    reg = 0x93;
    status = crisp_stc89_i2c_exchange(b, &reg, 1, sample, 1);
    if (status) return status;
    if (!(sample[0] & 1)) return CRISP_SENSOR_NOT_READY;
    reg = 0xb4;
    status = crisp_stc89_i2c_exchange(b, &reg, 1, sample, sizeof(sample));
#elif CRISP_STC89_SENSOR == MPU6050
    reg = 0x3b;
    status = crisp_stc89_i2c_exchange(b, &reg, 1, sample, sizeof(sample));
#elif CRISP_STC89_SENSOR == INA219 || CRISP_STC89_SENSOR == VEML7700
#if CRISP_STC89_SENSOR == INA219
    reg = 1;
#else
    reg = 4;
#endif
    status = crisp_stc89_i2c_exchange(b, &reg, 1, sample, 2);
    ++reg;
    if (!status)
        status = crisp_stc89_i2c_exchange(b, &reg, 1, sample + 2, 2);
#else
    {
        static const unsigned char command[2] = {0x20, 0x50};
        status = crisp_stc89_i2c_exchange(b, command, sizeof(command), 0, 0);
    }
    if (!status) status = wait_ms(25);
    if (!status) status = crisp_stc89_i2c_exchange(b, 0, 0, sample, sizeof(sample));
    if (!status && (sensor_crc(sample) != sample[2] || sensor_crc(sample + 3) != sample[5]))
        status = CRISP_SENSOR_BAD_CRC;
#endif
    sample_valid = status == 0;
    return status;
}
