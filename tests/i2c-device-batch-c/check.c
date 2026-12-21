/* SPDX-License-Identifier: MIT */
#include <assert.h>
#include <string.h>
#include <crisp/i2c_sensors.h>

struct frame {
    int address, output_length, input_length, status;
    unsigned char output[8], input[7];
};
struct transport {
    const struct frame *frames;
    int count, index, wait_after, wait_length, waits;
};

static int exchange(void *context, int address, const unsigned char *output,
    int output_length, unsigned char *input, int input_length)
{
    struct transport *wire = context;
    const struct frame *frame;
    assert(wire->index < wire->count);
    frame = &wire->frames[wire->index++];
    assert(address == frame->address);
    assert(output_length == frame->output_length && input_length == frame->input_length);
    if (output_length)
        assert(memcmp(output, frame->output, (size_t)output_length) == 0);
    if (wire->wait_after > 0 && wire->index > wire->wait_after)
        assert(wire->waits == 1);
    if (!frame->status && input_length)
        memcpy(input, frame->input, (size_t)input_length);
    return frame->status;
}

static int wait_ms(void *context, int ms)
{
    struct transport *wire = context;
    assert(wire->index == wire->wait_after && ms == wire->wait_length);
    ++wire->waits;
    return 0;
}

static void load(struct transport *wire, const struct frame *frames, int count)
{
    wire->frames = frames;
    wire->count = count;
    wire->index = wire->wait_after = wire->wait_length = wire->waits = 0;
}

static void rtc(const struct crisp_i2c_bus *bus, struct transport *wire)
{
    const struct frame frames[] = {
        {0x68, 1, 7, 0, {0}, {0xd9, 0x58, 0x71, 0x04, 0x29, 0x02, 0x28}},
        {0x68, 8, 0, 0, {0, 0x02, 0x01, 0x03, 0x03, 0x29, 0x02, 0x28}, {0}},
        {0x68, 1, 7, -3, {0}, {0}}
    };
    struct crisp_ds1307_clock reading;
    load(wire, frames, 3);
    assert(crisp_ds1307_read(bus, &reading) == 0);
    assert(reading.halted && reading.fields[CRISP_RTC_SECONDS] == 59);
    assert(reading.fields[CRISP_RTC_HOURS] == 23);
    assert(reading.fields[CRISP_RTC_DAY] == 29 && reading.fields[CRISP_RTC_YEAR] == 28);
    assert(crisp_ds1307_set_datetime(bus, 2027, 2, 29, 0, 3, 1, 2) == -1);
    assert(crisp_ds1307_set_datetime(bus, 2028, 2, 29, 0, 3, 1, 2) == 0);
    assert(crisp_ds1307_read(bus, &reading) == -3);
    assert(reading.halted && reading.fields[CRISP_RTC_SECONDS] == 59);
    assert(wire->index == 3);
}

static void expander(const struct crisp_i2c_bus *bus, struct transport *wire)
{
    const struct frame frames[] = {
        {0x21, 2, 0, 0, {0x0d, 0xf0}, {0}},
        {0x21, 2, 0, 0, {0x01, 0xf0}, {0}},
        {0x21, 2, 0, 0, {0x15, 0x0a}, {0}},
        {0x21, 1, 1, 0, {0x13}, {0xfa}},
        {0x21, 2, 0, -3, {0x0c, 0xff}, {0}}
    };
    load(wire, frames, 5);
    assert(crisp_mcp23017_configure_port(bus, 0x21, 1, 0xf0, 0xf0) == 0);
    assert(crisp_mcp23017_write_port(bus, 0x21, 1, 0x0a) == 0);
    assert(crisp_mcp23017_read_port(bus, 0x21, 1) == 0xfa);
    assert(crisp_mcp23017_write_port(bus, 0x21, 1, 256) == -1);
    assert(crisp_mcp23017_read_port(bus, 0x20, 2) == -1);
    assert(crisp_mcp23017_configure_port(bus, 0x21, 0, 0xff, 0xff) == -3);
    assert(wire->index == 5);
}

static void thermometer(const struct crisp_i2c_bus *bus, struct transport *wire)
{
    const struct frame frames[] = {
        {0x4f, 1, 0, 0, {0xee}, {0}},
        {0x4f, 1, 1, 0, {0xac}, {0}},
        {0x4f, 1, 1, 0, {0xac}, {0x80}},
        {0x4f, 1, 2, 0, {0xaa}, {0xe6, 0x80}},
        {0x4f, 1, 0, 0, {0x22}, {0}}
    };
    int half_degrees = 123;
    load(wire, frames, 5);
    assert(crisp_ds1621_start(bus, 0x4f) == 0);
    assert(crisp_ds1621_read(bus, 0x4f, &half_degrees) == CRISP_SENSOR_NOT_READY);
    assert(half_degrees == 123);
    assert(crisp_ds1621_read(bus, 0x4f, &half_degrees) == 0 && half_degrees == -51);
    assert(crisp_ds1621_stop(bus, 0x4f) == 0);
    assert(wire->index == 5);
}

static void accelerometer(const struct crisp_i2c_bus *bus, struct transport *wire)
{
    const struct frame frames[] = {
        {0x53, 1, 1, 0, {0}, {0xe6}},
        {0x1d, 1, 1, 0, {0}, {0xe5}},
        {0x1d, 2, 0, 0, {0x2d, 0}, {0}},
        {0x1d, 2, 0, 0, {0x31, 0x0b}, {0}},
        {0x1d, 2, 0, 0, {0x2c, 0x0a}, {0}},
        {0x1d, 2, 0, 0, {0x2d, 0x08}, {0}},
        {0x1d, 1, 6, 0, {0x32}, {0x80, 0, 0x00, 0xff, 0x23, 0x01}},
        {0x1d, 1, 6, -4, {0x32}, {0}}
    };
    int axes[3];
    load(wire, frames, 8);
    assert(crisp_adxl345_start(bus, 0x53) == CRISP_SENSOR_WRONG_ID);
    assert(crisp_adxl345_start(bus, 0x1d) == 0);
    assert(crisp_adxl345_read(bus, 0x1d, axes) == 0);
    assert(axes[0] == 128 && axes[1] == -256 && axes[2] == 291);
    assert(crisp_adxl345_read(bus, 0x1d, axes) == -4);
    assert(axes[0] == 128 && axes[1] == -256 && axes[2] == 291);
    assert(wire->index == 8);
}

static void humidity(const struct crisp_i2c_bus *bus, struct transport *wire)
{
    struct frame frames[] = {
        {0x44, 2, 0, 0, {0x24, 0x00}, {0}},
        {0x44, 0, 6, 0, {0}, {0xbe, 0xef, 0x92, 0xbe, 0xef, 0x92}}
    };
    struct crisp_sht3x_sample sample;
    int octet;
    for (octet = 2; octet < 6; octet += 3) {
        load(wire, frames, 2);
        wire->wait_after = 1;
        wire->wait_length = 15;
        assert(crisp_sht3x_read(bus, 0x44, &sample) == 0);
        assert(sample.centidegrees == 8552 && sample.hundredths_rh == 7458U);
        load(wire, frames, 2);
        wire->wait_after = 1;
        wire->wait_length = 15;
        frames[1].input[octet] ^= 1U;
        assert(crisp_sht3x_read(bus, 0x44, &sample) == CRISP_SENSOR_BAD_CRC);
        assert(sample.centidegrees == 8552 && sample.hundredths_rh == 7458U);
        frames[1].input[octet] ^= 1U;
    }
}

int main(void)
{
    struct transport wire;
    struct crisp_i2c_bus bus;
    bus.context = &wire;
    bus.exchange = exchange;
    bus.delay_ms = wait_ms;
    rtc(&bus, &wire);
    expander(&bus, &wire);
    thermometer(&bus, &wire);
    accelerometer(&bus, &wire);
    humidity(&bus, &wire);
    return 0;
}
