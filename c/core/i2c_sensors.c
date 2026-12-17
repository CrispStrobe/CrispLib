/* SPDX-License-Identifier: MIT */
#include <crisp/i2c_sensors.h>
#define CRISP_MEASURE_INA219
#define CRISP_MEASURE_SENSOR
#include <crisp/circuit_measurements.h>

static int accepts(int kind, int address)
{
    switch (kind) {
    case CRISP_SENSOR_TCS34725: return address == 0x29;
    case CRISP_SENSOR_INA219: return address >= 0x40 && address <= 0x4f;
    case CRISP_SENSOR_MPU6050: return address == 0x68 || address == 0x69;
    case CRISP_SENSOR_VEML7700: return address == 0x10;
    case CRISP_SENSOR_SGP30: return address == 0x58;
    default: return 0;
    }
}

static int get(const struct crisp_i2c_bus *bus, int address, unsigned char reg,
    unsigned char *data, int count)
{
    return bus->exchange(bus->context, address, &reg, 1, data, count);
}

static int put(const struct crisp_i2c_bus *bus, int address, unsigned char reg,
    unsigned char value)
{
    unsigned char bytes[2];
    bytes[0] = reg;
    bytes[1] = value;
    return bus->exchange(bus->context, address, bytes, 2, 0, 0);
}

static int check_id(const struct crisp_i2c_bus *bus, int address,
    unsigned char reg, unsigned char expected)
{
    unsigned char value;
    int status = get(bus, address, reg, &value, 1);
    return status ? status : value == expected ? 0 : CRISP_SENSOR_WRONG_ID;
}

static int tcs_start(const struct crisp_i2c_bus *bus, int address)
{
    int status = check_id(bus, address, 0x92, 0x44);
    if (!status) status = put(bus, address, 0x80, 1);
    if (!status) status = bus->delay_ms(bus->context, 3);
    if (!status) status = put(bus, address, 0x81, 0xc0);
    if (!status) status = put(bus, address, 0x8f, 0);
    if (!status) status = put(bus, address, 0x80, 3);
    return status ? status : bus->delay_ms(bus->context, 180);
}

static int mpu_start(const struct crisp_i2c_bus *bus, int address)
{
    int status = check_id(bus, address, 0x75, 0x68);
    if (!status) status = put(bus, address, 0x6b, 1);
    if (!status) status = put(bus, address, 0x1b, 0);
    if (!status) status = put(bus, address, 0x1c, 0);
    return status ? status : bus->delay_ms(bus->context, 100);
}

int crisp_sensor_init(const struct crisp_i2c_bus *bus, int kind, int address)
{
    static const unsigned char veml_config[3] = {0, 0, 0};
    unsigned char config[2];
    int status;
    if (!bus || !bus->exchange || !accepts(kind, address))
        return CRISP_SENSOR_INVALID;
    if (kind == CRISP_SENSOR_INA219)
        return get(bus, address, 0, config, 2);
    if (!bus->delay_ms)
        return CRISP_SENSOR_INVALID;
    switch (kind) {
    case CRISP_SENSOR_TCS34725: return tcs_start(bus, address);
    case CRISP_SENSOR_MPU6050: return mpu_start(bus, address);
    case CRISP_SENSOR_VEML7700:
        status = bus->exchange(bus->context, address, veml_config, 3, 0, 0);
        return status ? status : bus->delay_ms(bus->context, 110);
    default: return CRISP_SENSOR_INVALID;
    }
}

static unsigned short big_word(const unsigned char *data)
{
    return (unsigned short)((unsigned)data[0] * 256U + data[1]);
}

static unsigned short little_word(const unsigned char *data)
{
    return (unsigned short)((unsigned)data[1] * 256U + data[0]);
}

static int read_pair(const struct crisp_i2c_bus *bus, int address,
    int kind, struct crisp_sensor_sample *sample)
{
    int ina = kind == CRISP_SENSOR_INA219;
    unsigned char bytes[4];
    int status = get(bus, address, ina ? 1 : 4, bytes, 2);
    if (!status) status = get(bus, address, ina ? 2 : 5, bytes + 2, 2);
    if (status) return status;
    if (ina) {
        sample->words[0] = big_word(bytes);
        sample->words[1] = big_word(bytes + 2);
    } else {
        sample->words[0] = little_word(bytes);
        sample->words[1] = little_word(bytes + 2);
    }
    sample->count = 2;
    return 0;
}

static unsigned sensor_crc(const unsigned char *data)
{
    unsigned state = 0xffU;
    int index, bit;
    for (index = 0; index < 2; ++index) {
        state ^= data[index];
        for (bit = 0; bit < 8; ++bit)
            state = ((state << 1) ^ ((state & 0x80U) ? 0x31U : 0U)) & 0xffU;
    }
    return state;
}

static int sgp_raw(const struct crisp_i2c_bus *bus, int address,
    struct crisp_sensor_sample *sample)
{
    const unsigned char command[2] = {0x20, 0x50};
    unsigned char bytes[6];
    int status;
    if (!bus->delay_ms) return CRISP_SENSOR_INVALID;
    status = bus->exchange(bus->context, address, command, 2, 0, 0);
    if (!status) status = bus->delay_ms(bus->context, 25);
    if (!status) status = bus->exchange(bus->context, address, 0, 0, bytes, 6);
    if (status) return status;
    if (sensor_crc(bytes) != bytes[2] || sensor_crc(bytes + 3) != bytes[5])
        return CRISP_SENSOR_BAD_CRC;
    sample->words[0] = big_word(bytes);
    sample->words[1] = big_word(bytes + 3);
    sample->count = 2;
    return 0;
}

int crisp_sensor_read(const struct crisp_i2c_bus *bus, int kind, int address,
    struct crisp_sensor_sample *sample)
{
    unsigned char bytes[14];
    int status, field;
    if (!sample) return CRISP_SENSOR_INVALID;
    sample->count = 0;
    if (!bus || !bus->exchange || !accepts(kind, address))
        return CRISP_SENSOR_INVALID;
    sample->kind = kind;
    switch (kind) {
    case CRISP_SENSOR_TCS34725:
        status = get(bus, address, 0x93, bytes, 1);
        if (status) return status;
        if (!(bytes[0] & 1)) return CRISP_SENSOR_NOT_READY;
        status = get(bus, address, 0xb4, bytes, 8);
        if (status) return status;
        for (field = 0; field < 4; ++field)
            sample->words[field] = little_word(bytes + 2 * field);
        sample->count = 4;
        return 0;
    case CRISP_SENSOR_MPU6050:
        status = get(bus, address, 0x3b, bytes, 14);
        if (status) return status;
        for (field = 0; field < 7; ++field)
            sample->words[field] = big_word(bytes + 2 * field);
        sample->count = 7;
        return 0;
    case CRISP_SENSOR_INA219:
    case CRISP_SENSOR_VEML7700:
        return read_pair(bus, address, kind, sample);
    case CRISP_SENSOR_SGP30:
        return sgp_raw(bus, address, sample);
    default: return CRISP_SENSOR_INVALID;
    }
}

int crisp_sensor_byte(const struct crisp_sensor_sample *sample, int field, int byte)
{
    unsigned word;
    if (!sample || field < 0 || field >= sample->count || field >= 7 || byte < 0 || byte > 1)
        return CRISP_SENSOR_INVALID;
    word = sample->words[field];
    return (int)(byte ? word >> 8 : word & 255U);
}


int crisp_ina219_value(const struct crisp_sensor_sample *sample, int field, int shunt_milliohms)
{
    if (!sample || sample->kind != CRISP_SENSOR_INA219 || sample->count != 2)
        return field == 0 ? CRISP_SENSOR_INVALID : CRISP_MEASUREMENT_UNAVAILABLE;
    return crisp_ina219_convert(sample->words[0], sample->words[1], field, shunt_milliohms);
}

int crisp_sensor_value(const struct crisp_sensor_sample *sample, int kind, int field, int view)
{
    if (!sample || kind != sample->kind || field < 0 || field >= sample->count || field >= 7)
        return kind == CRISP_SENSOR_MPU6050 ? CRISP_MEASUREMENT_UNAVAILABLE : CRISP_SENSOR_INVALID;
    return crisp_sensor_convert(kind, field, view, sample->words[field]);
}
