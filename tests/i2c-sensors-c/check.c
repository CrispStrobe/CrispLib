/* SPDX-License-Identifier: MIT */
#include <assert.h>
#include <string.h>
#include <crisp/i2c_sensors.h>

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

    for (corrupt = 1; corrupt <= 2; ++corrupt) {
        fake.phase = 0;
        fake.bad_crc = corrupt;
        assert(crisp_sensor_read(&bus, CRISP_SENSOR_SGP30, 0x58, &sample) == CRISP_SENSOR_BAD_CRC);
        assert(fake.phase == 3 && sample.count == 0);
        assert(crisp_sensor_byte(&sample, 0, 0) == CRISP_SENSOR_INVALID);
    }
    assert(crisp_sensor_read(&bus, CRISP_SENSOR_TCS34725, 0x29, &sample) == CRISP_SENSOR_NOT_READY);
    assert(sample.count == 0);
    assert(crisp_sensor_read(&bus, CRISP_SENSOR_VEML7700, 0x11, &sample) == CRISP_SENSOR_INVALID);
    return 0;
}
