/* SPDX-License-Identifier: MIT */
#include <assert.h>
#include <string.h>
#include <crisp/circuit_devices.h>

struct frame {
    int address, writes, reads;
    unsigned char output[2], input[8];
    int status;
};

struct fake {
    const struct frame *frames;
    int count, index, waited;
};

static int exchange(void *context, int address, const unsigned char *output,
    int writes, unsigned char *input, int reads)
{
    struct fake *fake = context;
    const struct frame *expected;
    assert(fake->index < fake->count);
    expected = fake->frames + fake->index++;
    assert(address == expected->address && writes == expected->writes && reads == expected->reads);
    if (writes)
        assert(memcmp(expected->output, output, writes) == 0);
    if (reads && !expected->status)
        memcpy(input, expected->input, reads);
    return expected->status;
}

static int delay_ms(void *context, int milliseconds)
{
    struct fake *fake = context;
    fake->waited += milliseconds;
    return 0;
}

static void reset(struct fake *fake, const struct frame *frames, int count)
{
    assert(fake->index == fake->count);
    fake->frames = frames;
    fake->count = count;
    fake->index = fake->waited = 0;
}

int main(void)
{
    static const struct frame light[] = {
        {0x5c, 1, 0, {0x10}, {0}, 0},
        {0x5c, 0, 2, {0}, {0xbb, 0x80}, 0},
        {0x23, 0, 2, {0}, {0}, -3}
    };
    static const struct frame angle[] = {
        {0x36, 1, 2, {0x0c}, {0xfc, 0x00}, 0},
        {0x36, 1, 1, {0x0b}, {0x20}, 0}
    };
    static const struct frame oled[] = {
        {0x3c, 2, 0, {0, 0xb7}, {0}, 0},
        {0x3c, 2, 0, {0, 0x0e}, {0}, 0},
        {0x3c, 2, 0, {0, 0x17}, {0}, 0},
        {0x3c, 2, 0, {0x40, 0x81}, {0}, 0},
        {0x3c, 2, 0, {0x40, 0x24}, {0}, 0},
        {0x3d, 2, 0, {0, 0xae}, {0}, -3}
    };
    /* Bosch reference coefficients for raw P=415148 and T=519888. */
    static const struct frame bmp[] = {
        {0x76, 1, 1, {0xd0}, {0x58}, 0},
        {0x76, 2, 0, {0xf4, 0x27}, {0}, 0},
        {0x76, 1, 8, {0x88}, {0x70, 0x6b, 0x43, 0x67, 0x18, 0xfc, 0x7d, 0x8e}, 0},
        {0x76, 1, 8, {0x90}, {0x43, 0xd6, 0xd0, 0x0b, 0x27, 0x0b, 0x8c, 0x00}, 0},
        {0x76, 1, 8, {0x98}, {0xf9, 0xff, 0x8c, 0x3c, 0xf8, 0xc6, 0x70, 0x17}, 0},
        {0x76, 1, 6, {0xf7}, {0x65, 0x5a, 0xc0, 0x7e, 0xed, 0x00}, 0},
        {0x76, 1, 8, {0x88}, {0}, -3}
    };
    unsigned lux = 0;
    unsigned char pixels[] = {0x81, 0x24};
    struct crisp_bmp280_sample sample;
    struct fake fake = {0, 0, 0, 0};
    struct crisp_i2c_bus bus;
#if defined(CRISP_BMP280_FIXED32)
    /* Bosch's 32-bit compensation rounds this vector to 10066 daPa. */
    const unsigned expected_pressure = 10066;
#else
    const unsigned expected_pressure = 10065;
#endif
    bus.context = &fake;
    bus.exchange = exchange;
    bus.delay_ms = delay_ms;
    reset(&fake, light, 3);
    assert(crisp_bh1750_start(&bus, 0x23 + 1) == -1);
    assert(crisp_bh1750_start(&bus, 0x5c) == 0 && fake.waited == 180);
    assert(crisp_bh1750_lux(&bus, 0x5c, &lux) == 0 && lux == 40000U);
    assert(crisp_bh1750_lux(&bus, 0x23, &lux) == -3 && lux == 40000U);
    reset(&fake, angle, 2);
    assert(crisp_as5600_read(&bus, 5) == -1);
    assert(crisp_as5600_read(&bus, 0) == 3072);
    assert(crisp_as5600_read(&bus, 2) == 32);
    reset(&fake, oled, 6);
    assert(crisp_ssd1306_page(&bus, 0x3c, 7, 127, pixels, 2) == -1);
    assert(crisp_ssd1306_page(&bus, 0x3c, 7, 126, pixels, 2) == 0);
    assert(crisp_ssd1306_init(&bus, 0x3d) == -3);
    reset(&fake, bmp, 7);
    assert(crisp_bmp280_start(&bus, 0x76) == 0 && fake.waited == 10);
    assert(crisp_bmp280_read(&bus, 0x76, &sample) == 0);
    assert(sample.centidegrees == 2508 && sample.decapascals == expected_pressure);
    assert(crisp_bmp280_read(&bus, 0x76, &sample) == -3);
    assert(sample.centidegrees == 2508 && sample.decapascals == expected_pressure);
    assert(fake.index == fake.count);
    assert(crisp_servo_duty(1) == 5 && crisp_servo_duty(2) == 10 && crisp_servo_duty(3) == -1);
    return 0;
}
