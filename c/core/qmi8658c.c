/* SPDX-License-Identifier: MIT */
#include "crisp/qmi8658c.h"

enum {
    WHO_AM_I = 0x00, CTRL1 = 0x02, CTRL2 = 0x03, CTRL3 = 0x04, CTRL5 = 0x06,
    CTRL7 = 0x08, CTRL8 = 0x09, CTRL9 = 0x0a, CAL1_L = 0x0b, STATUSINT = 0x2d,
    TEMP_L = 0x33, GZ_H = 0x40, RESET_RESULT = 0x4d, RESET = 0x60,
    COMMAND_DONE = 0x80, LOCKED = 2, AVAILABLE = 1,
    INVALID = -1, WRONG_CHIP = -2, TIMEOUT = -3
};

static int read_registers(const struct crisp_qmi8658c *imu, unsigned char reg,
                          unsigned char *data, int size)
{
    return imu->bus->exchange(imu->bus->context, imu->address, &reg, 1, data, size);
}

static int write_byte(const struct crisp_qmi8658c *imu, unsigned char reg, unsigned char value)
{
    unsigned char frame[2];
    frame[0] = reg;
    frame[1] = value;
    return imu->bus->exchange(imu->bus->context, imu->address, frame, 2, 0, 0);
}

static int wait_ms(const struct crisp_qmi8658c *imu, int ms)
{
    return imu->bus->delay_ms(imu->bus->context, ms);
}

static int wait_status(const struct crisp_qmi8658c *imu, int bit, int expected, int attempts)
{
    unsigned char flags;
    int result;
    while (attempts-- > 0) {
        result = read_registers(imu, STATUSINT, &flags, 1);
        if (result) return result;
        if (!!(flags & bit) == expected) return 0;
        result = wait_ms(imu, 1);
        if (result) return result;
    }
    return TIMEOUT;
}

static int set_clock_gating(const struct crisp_qmi8658c *imu, int enabled)
{
    int result = write_byte(imu, CAL1_L, (unsigned char)!enabled);
    if (!result) result = write_byte(imu, CTRL9, 0x12);
    if (!result) result = wait_status(imu, COMMAND_DONE, 1, 25);
    if (!result) result = write_byte(imu, CTRL9, 0);
    if (!result) result = wait_status(imu, COMMAND_DONE, 0, 25);
    return result;
}

static int range_code(int range, int first, int last)
{
    int code = 0;
    while (first < range && first < last) {
        first *= 2;
        ++code;
    }
    return first == range ? code : INVALID;
}

static int filter_code(int filter)
{
    return filter ? 1 + (filter - 1) * 2 : 0;
}

int crisp_qmi8658c_begin(struct crisp_qmi8658c *imu, const struct crisp_i2c_bus *bus, int address,
                        const struct crisp_qmi8658c_config *config)
{
    static const struct crisp_qmi8658c_config defaults = {
        2, 256, CRISP_QMI8658C_112_HZ, CRISP_QMI8658C_FILTER_5_39_PERCENT, CRISP_QMI8658C_FILTER_5_39_PERCENT
    };
    int accel, gyro, result, filter;
    unsigned char value;
    if (!config) config = &defaults;
    accel = range_code(config->accel_g, 2, 16);
    gyro = range_code(config->gyro_dps, 16, 1024);
    if (!imu || !bus || !bus->exchange || !bus->delay_ms ||
        (address != CRISP_QMI8658C_ADDRESS_HIGH && address != CRISP_QMI8658C_ADDRESS_LOW) ||
        accel < 0 || gyro < 0 || (unsigned int)config->rate > CRISP_QMI8658C_28_HZ ||
        (unsigned int)config->accel_filter > CRISP_QMI8658C_FILTER_13_37_PERCENT ||
        (unsigned int)config->gyro_filter > CRISP_QMI8658C_FILTER_13_37_PERCENT) return INVALID;
    imu->active = 0;
    imu->bus = bus;
    imu->address = (unsigned char)address;
    result = read_registers(imu, WHO_AM_I, &value, 1);
    if (result || value != 5) return result ? result : WRONG_CHIP;
    result = write_byte(imu, RESET, 0xb0);
    if (!result) result = wait_ms(imu, 20);
    if (!result) result = read_registers(imu, RESET_RESULT, &value, 1);
    if (result || value != 0x80) return result ? result : TIMEOUT;
    filter = filter_code(config->accel_filter) | (filter_code(config->gyro_filter) << 4);
    result = write_byte(imu, CTRL1, 0x40); /* Address increment and little endian. */
    if (!result) result = write_byte(imu, CTRL2, (unsigned char)((accel << 4) | config->rate));
    if (!result) result = write_byte(imu, CTRL3, (unsigned char)((gyro << 4) | config->rate));
    if (!result) result = write_byte(imu, CTRL5, (unsigned char)filter);
    if (!result) result = write_byte(imu, CTRL8, 0x80); /* CTRL9 handshake via STATUSINT. */
    if (!result) result = set_clock_gating(imu, 0);
    if (!result) result = write_byte(imu, CTRL7, 0x83);
    if (result) return result;
    imu->accel_g = (unsigned int)config->accel_g;
    imu->gyro_dps = (unsigned int)config->gyro_dps;
    imu->active = 1;
    return 0;
}

static int signed_word(const unsigned char *bytes)
{
    unsigned int value = ((unsigned int)bytes[1] << 8) | bytes[0];
    if (value & 0x8000u) return -1 - (int)(0xffffu - value);
    return (int)value;
}

int crisp_qmi8658c_read_raw(struct crisp_qmi8658c *imu, struct crisp_qmi8658c_raw *sample)
{
    unsigned char flags, data[14];
    int result, axis;
    if (!imu || !imu->active || !sample) return INVALID;
    result = read_registers(imu, STATUSINT, &flags, 1);
    if (result || !(flags & (AVAILABLE | LOCKED))) return result;
    if (!(flags & LOCKED)) {
        result = wait_status(imu, LOCKED, 1, 4);
        if (result) return result;
    }
    result = read_registers(imu, TEMP_L, data, sizeof data);
    if (result) {
        /* A short transfer can leave the sample locked until the last byte is read. */
        (void)read_registers(imu, GZ_H, &flags, 1);
        return result;
    }
    sample->temperature = signed_word(data);
    for (axis = 0; axis < 3; ++axis) {
        sample->accel[axis] = signed_word(data + 2 + axis * 2);
        sample->gyro[axis] = signed_word(data + 8 + axis * 2);
    }
    return 1;
}

/* Small targets can link just the integer/raw acquisition path. */
#ifndef CRISP_QMI8658C_RAW_ONLY
int crisp_qmi8658c_read(struct crisp_qmi8658c *imu, struct crisp_qmi8658c_sample *sample)
{
    struct crisp_qmi8658c_raw raw;
    int result, axis;
    if (!sample) return INVALID;
    result = crisp_qmi8658c_read_raw(imu, &raw);
    if (result != 1) return result;
    sample->temperature_c = raw.temperature / 256.0f;
    for (axis = 0; axis < 3; ++axis) {
        sample->accel_g[axis] = (raw.accel[axis] / 32768.0f) * imu->accel_g;
        sample->gyro_dps[axis] = (raw.gyro[axis] / 32768.0f) * imu->gyro_dps;
    }
    return 1;
}

#endif

int crisp_qmi8658c_end(struct crisp_qmi8658c *imu)
{
    unsigned char ignored;
    int result;
    if (!imu || !imu->active) return INVALID;
    result = write_byte(imu, CTRL7, 0);
    if (result) return result;
    imu->active = 0;
    result = read_registers(imu, GZ_H, &ignored, 1);
    return result ? result : set_clock_gating(imu, 1);
}
