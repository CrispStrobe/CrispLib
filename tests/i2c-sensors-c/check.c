/* SPDX-License-Identifier: MIT */
#include <assert.h>
#include <string.h>
#include <crisp/i2c_sensors.h>
#include <crisp/circuit_measurements.h>

struct gas_bus {
    int phase;
    int bad_crc;
};

static int exchange(void *context, int address, const unsigned char *output,
    int write_count, unsigned char *input, int read_count)
{
    struct gas_bus *fake = context;
    const unsigned char valid[6] = {0xbe, 0xef, 0x92, 0xbe, 0xef, 0x92};
    if (address == 0x29) {
        assert(write_count == 1 && output[0] == 0x93 && read_count == 1);
        input[0] = 0;
        return 0;
    }
    if (address == 0x40) {
        assert(write_count == 1 && read_count == 2);
        if (output[0] == 1) {
            input[0] = 0xfb;
            input[1] = 0x1e; /* -1250 in 10 microvolt steps. */
        } else {
            assert(output[0] == 2);
            input[0] = 0x25;
            input[1] = 0x82; /* 4.8 V and conversion ready. */
        }
        return 0;
    }
    assert(address == 0x58);
    if (fake->phase == 0) {
        assert(write_count == 2 && output[0] == 0x20 && output[1] == 0x50 && read_count == 0);
        fake->phase = 1;
    } else {
        assert(fake->phase == 2 && write_count == 0 && read_count == 6);
        memcpy(input, valid, sizeof valid);
        input[fake->bad_crc == 2 ? 5 : 2] ^= fake->bad_crc != 0;
        fake->phase = 3;
    }
    return 0;
}

static int delay_ms(void *context, int ms)
{
    struct gas_bus *fake = context;
    assert(fake->phase == 1 && ms == 25);
    fake->phase = 2;
    return 0;
}

int main(void)
{
    struct gas_bus fake = {0, 0};
    struct crisp_i2c_bus bus;
    struct crisp_sensor_sample sample;
    int corrupt;
    bus.context = &fake;
    bus.exchange = exchange;
    bus.delay_ms = delay_ms;
    assert(crisp_sensor_read(&bus, CRISP_SENSOR_SGP30, 0x58, &sample) == 0);
    assert(fake.phase == 3 && sample.count == 2);
    assert(crisp_sensor_byte(&sample, 1, 0) == 0xef);
    assert(crisp_sensor_byte(&sample, 1, 1) == 0xbe);
    assert(crisp_sensor_byte(&sample, 2, 0) == CRISP_SENSOR_INVALID);
    assert(crisp_sensor_byte(&sample, 0, 2) == CRISP_SENSOR_INVALID);

    assert(crisp_ina219_value(&sample, 0, 0) == CRISP_SENSOR_INVALID);
    assert(crisp_ina219_value(&sample, 1, 0) == CRISP_MEASUREMENT_UNAVAILABLE);
    assert(crisp_sensor_read(&bus, CRISP_SENSOR_INA219, 0x40, &sample) == 0);
    assert(crisp_ina219_value(&sample, 0, 0) == 4800);
    assert(crisp_ina219_value(&sample, 1, 0) == -125);
    assert(crisp_ina219_value(&sample, 2, 100) == -125);
    assert(crisp_ina219_value(&sample, 3, 100) == -600);
    sample.words[1] |= 1U;
    assert(crisp_ina219_value(&sample, 2, 100) == CRISP_MEASUREMENT_UNAVAILABLE);
    assert(crisp_ina219_value(&sample, 0, 0) == 4800);
    sample.words[1] = 65534U;
    sample.words[0] = 32768U;
    assert(crisp_ina219_value(&sample, 0, 0) == 32764);
    assert(crisp_ina219_value(&sample, 1, 0) == -3277);
    assert(crisp_ina219_value(&sample, 2, 1) == CRISP_MEASUREMENT_UNAVAILABLE);
    assert(crisp_sensor_read(&bus, CRISP_SENSOR_INA219, 0x50, &sample) == CRISP_SENSOR_INVALID);
    assert(crisp_ina219_value(&sample, 3, 100) == CRISP_MEASUREMENT_UNAVAILABLE);

    for (corrupt = 1; corrupt <= 2; ++corrupt) {
        fake.phase = 0;
        fake.bad_crc = corrupt;
        assert(crisp_sensor_read(&bus, CRISP_SENSOR_SGP30, 0x58, &sample) == CRISP_SENSOR_BAD_CRC);
        assert(fake.phase == 3 && sample.count == 0);
        assert(crisp_sensor_byte(&sample, 0, 0) == CRISP_SENSOR_INVALID);
    }
    sample.kind = CRISP_SENSOR_TCS34725;
    sample.count = 4;
    sample.words[0] = 32768U;
    sample.words[3] = 65535U;
    assert(crisp_sensor_value(&sample, CRISP_SENSOR_TCS34725, 0, 0) == 32);
    assert(crisp_sensor_value(&sample, CRISP_SENSOR_TCS34725, 0, 1) == 768);
    assert(crisp_sensor_value(&sample, CRISP_SENSOR_TCS34725, 3, 0) == 65);
    assert(crisp_sensor_value(&sample, CRISP_SENSOR_TCS34725, 3, 1) == 535);
    assert(crisp_sensor_value(&sample, CRISP_SENSOR_VEML7700, 0, 0) == CRISP_SENSOR_INVALID);

    sample.kind = CRISP_SENSOR_VEML7700;
    sample.count = 2;
    sample.words[0] = 40000U;
    assert(crisp_sensor_value(&sample, CRISP_SENSOR_VEML7700, 0, 0) == 2688);

    sample.kind = CRISP_SENSOR_MPU6050;
    sample.count = 7;
    sample.words[0] = 4096U;
    sample.words[1] = 57344U; /* -8192 */
    sample.words[2] = 32768U; /* -32768 */
    sample.words[3] = 20400U;
    sample.words[4] = 62916U; /* -2620 */
    sample.words[5] = 6550U;
    assert(crisp_sensor_value(&sample, CRISP_SENSOR_MPU6050, 0, 0) == 250);
    assert(crisp_sensor_value(&sample, CRISP_SENSOR_MPU6050, 1, 0) == -500);
    assert(crisp_sensor_value(&sample, CRISP_SENSOR_MPU6050, 2, 0) == -2000);
    assert(crisp_sensor_value(&sample, CRISP_SENSOR_MPU6050, 3, 0) == 965);
    assert(crisp_sensor_value(&sample, CRISP_SENSOR_MPU6050, 4, 0) == -200);
    assert(crisp_sensor_value(&sample, CRISP_SENSOR_MPU6050, 5, 0) == 500);
    assert(crisp_sensor_value(&sample, CRISP_SENSOR_MPU6050, 7, 0) == CRISP_MEASUREMENT_UNAVAILABLE);
    assert(crisp_sensor_read(&bus, CRISP_SENSOR_TCS34725, 0x29, &sample) == CRISP_SENSOR_NOT_READY);
    assert(sample.count == 0);
    assert(crisp_sensor_value(&sample, CRISP_SENSOR_MPU6050, 5, 0) == CRISP_MEASUREMENT_UNAVAILABLE);
    assert(crisp_sensor_read(&bus, CRISP_SENSOR_VEML7700, 0x11, &sample) == CRISP_SENSOR_INVALID);
    return 0;
}
