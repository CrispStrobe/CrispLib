/* SPDX-License-Identifier: MIT */
#include <assert.h>
#include <stddef.h>
#include <string.h>
#include <crisp/i2c_peripherals.h>
#include <crisp/spi_peripherals.h>

struct script {
    int calls;
    int address;
    int status;
    int send_count;
    int read_count;
    int delay;
    int fail_count;
    unsigned char sent[32][3];
    unsigned char frame[9];
    int probe_count;
    int busy_probes;
    unsigned char reply[8];
};

static int exchange(void *context, int address, const unsigned char *output,
    int write_count, unsigned char *input, int read_count)
{
    struct script *state = context;
    int slot = state->calls++;
    assert(slot < 32 && write_count <= 9 && read_count <= 8);
    state->address = address;
    state->send_count = write_count;
    state->read_count = read_count;
    if (write_count) {
        memcpy(state->sent[slot], output, (size_t)(write_count < 3 ? write_count : 3));
        memcpy(state->frame, output, (size_t)write_count);
    }
    if (!write_count && !read_count) {
        ++state->probe_count;
        if (state->busy_probes) {
            --state->busy_probes;
            return -3;
        }
    }
    if (state->fail_count && state->calls == state->fail_count)
        return -4;
    if (read_count && !state->status)
        memcpy(input, state->reply, (size_t)read_count);
    return state->status;
}

static int delay_ms(void *context, int ms)
{
    struct script *state = context;
    state->delay += ms;
    return 0;
}

static int transfer(void *context, const unsigned char *output, unsigned char *input, int count)
{
    struct script *state = context;
    int slot = state->calls++;
    assert(slot < 32 && (count == 2 || count == 3));
    memcpy(state->sent[slot], output, (size_t)count);
    if (state->fail_count && state->calls == state->fail_count)
        return -5;
    if (input)
        memcpy(input, state->reply, (size_t)count);
    return 0;
}

static void test_rtc(const struct crisp_i2c_bus *bus, struct script *test)
{
    unsigned char fields[CRISP_RTC_FIELDS];
    static const unsigned char raw[] = {0x59, 0x21, 0x71, 0x06, 0x29, 0x02, 0x24};
    static const unsigned char expected[] = {59, 21, 23, 6, 29, 2, 24};
    int quarters;

    memcpy(test->reply, raw, sizeof(raw));
    assert(crisp_ds3231_snapshot(bus, fields) == 0);
    assert(memcmp(fields, expected, sizeof(expected)) == 0);
    assert(test->address == 0x68 && test->send_count == 1 && test->read_count == 7);
    assert(test->sent[0][0] == 0);
    test->reply[2] = 0x52; /* 12 AM */
    assert(crisp_ds3231_snapshot(bus, fields) == 0 && fields[2] == 0);
    test->reply[2] = 0x72; /* 12 PM */
    assert(crisp_ds3231_snapshot(bus, fields) == 0 && fields[2] == 12);
    test->reply[5] = 0x82;
    assert(crisp_ds3231_snapshot(bus, fields) == -1 && fields[5] == 2);
    test->reply[5] = 0x02;
    test->reply[1] = 0x2a;
    assert(crisp_ds3231_snapshot(bus, fields) == -1 && fields[1] == 21);

    test->calls = 0;
    assert(crisp_ds3231_set_field(bus, CRISP_RTC_MINUTES, 34) == 0);
    assert(test->sent[0][0] == 1 && test->sent[0][1] == 0x34);
    assert(crisp_ds3231_set_field(bus, CRISP_RTC_SECONDS, 60) == -1);
    assert(crisp_ds3231_set_field(bus, CRISP_RTC_MONTH, 0) == -1);
    assert(test->calls == 1);
    test->reply[0] = 0x88;
    assert(crisp_ds3231_oscillator_stopped(bus) == 1 && test->sent[1][0] == 0x0f);
    assert(crisp_ds3231_clear_oscillator_flag(bus) == 0);
    assert(test->sent[3][0] == 0x0f && test->sent[3][1] == 0x0b);

    test->reply[0] = 0xf5;
    test->reply[1] = 0xc0;
    assert(crisp_ds3231_temperature(bus, &quarters) == 0 && quarters == -41);
    assert(test->sent[4][0] == 0x11 && test->read_count == 2);
    test->status = -3;
    assert(crisp_ds3231_temperature(bus, &quarters) == -3 && quarters == -41);
}

static void test_calendar(const struct crisp_i2c_bus *bus, struct script *test)
{
    static const unsigned char expected[] = {0, 0x59, 0x58, 0x23, 0x04, 0x29, 0x02, 0x24};

    memset(test, 0, sizeof(*test));
    assert(crisp_ds3231_set_datetime(bus, 2023, 2, 29, 4, 23, 58, 59) == -1);
    assert(crisp_ds3231_set_datetime(bus, 2024, 4, 31, 4, 23, 58, 59) == -1);
    assert(crisp_ds3231_set_datetime(bus, 2100, 1, 1, 1, 0, 0, 0) == -1);
    assert(crisp_ds3231_set_datetime(bus, 1999, 12, 31, 5, 23, 59, 59) == -1);
    assert(crisp_ds3231_set_datetime(bus, 2024, 2, 29, 8, 23, 58, 59) == -1);
    assert(crisp_ds3231_set_datetime(bus, 2024, 2, 29, 4, 24, 58, 59) == -1);
    assert(crisp_ds3231_set_datetime(bus, 2024, 2, 29, 4, 23, 60, 59) == -1);
    assert(test->calls == 0);
    assert(crisp_ds3231_set_datetime(bus, 2024, 2, 29, 4, 23, 58, 59) == 0);
    assert(test->calls == 1 && test->address == 0x68 && test->read_count == 0);
    assert(test->send_count == (int)sizeof(expected));
    assert(memcmp(test->frame, expected, sizeof(expected)) == 0);
    assert(crisp_ds3231_set_datetime(bus, 2024, 2, 29, 0, 23, 58, 59) == 0);
    assert(test->frame[4] == 5); /* Thursday */
    assert(crisp_ds3231_set_datetime(bus, 2000, 1, 1, 0, 0, 0, 0) == 0);
    assert(test->frame[4] == 7); /* Saturday */
    assert(crisp_ds3231_set_datetime(bus, 2099, 12, 31, 0, 0, 0, 0) == 0);
    assert(test->frame[4] == 5); /* Thursday */
    test->status = -3;
    assert(crisp_ds3231_set_datetime(bus, 2000, 2, 29, 2, 0, 0, 0) == -3);
}

static void test_eeprom_blocks(const struct crisp_i2c_bus *bus, struct script *test)
{
    static const unsigned char data[] = {10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20};
    unsigned char output[sizeof(data)];
    int done;

    memset(test, 0, sizeof(*test));
    assert(crisp_at24c02_write_block(bus, 0x50, 255, data, 2, &done) == -1 && done == 0);
    assert(crisp_at24c02_read_block(bus, 0x50, -1, output, 1, &done) == -1 && done == 0);
    assert(crisp_at24c02_write_block(bus, 0x57, 256, NULL, 0, &done) == 0 && done == 0);
    assert(crisp_at24c02_read_block(bus, 0x50, 256, NULL, 1, &done) == -1 && done == 0);
    assert(test->calls == 0);

    test->busy_probes = 2;
    assert(crisp_at24c02_write_block(bus, 0x57, 7, data, sizeof(data), &done) == 0);
    assert(done == (int)sizeof(data) && test->calls == 8);
    assert(test->delay == 2 && test->probe_count == 5);
    assert(test->sent[0][0] == 7 && test->sent[0][1] == 10);
    assert(test->sent[4][0] == 8 && test->sent[4][1] == 11);
    assert(test->sent[6][0] == 16 && test->sent[6][1] == 19 && test->sent[6][2] == 20);

    memset(test, 0, sizeof(*test));
    test->fail_count = 3;
    assert(crisp_at24c02_write_block(bus, 0x50, 7, data, sizeof(data), &done) == -4);
    assert(done == 1 && test->calls == 3);

    memset(test, 0, sizeof(*test));
    test->busy_probes = 10;
    assert(crisp_at24c02_write_block(bus, 0x50, 255, data, 1, &done) == -3);
    assert(done == 0 && test->probe_count == 6 && test->delay == 5);

    memset(test, 0, sizeof(*test));
    memset(output, 0x55, sizeof(output));
    memcpy(test->reply, data, sizeof(test->reply));
    test->fail_count = 2;
    assert(crisp_at24c02_read_block(bus, 0x50, 245, output, sizeof(output), &done) == -4);
    assert(done == 8 && test->sent[0][0] == 245 && test->sent[1][0] == 253);
    assert(memcmp(output, data, 8) == 0);
    assert(output[8] == 0x55 && output[10] == 0x55);
}

static void test_memory_dac(const struct crisp_i2c_bus *bus, struct script *test)
{
    memset(test, 0, sizeof(*test));
    assert(crisp_mcp4725_write(bus, 0x63, 0xabc) == 0);
    assert(test->address == 0x63 && test->send_count == 2 && test->read_count == 0);
    assert(test->sent[0][0] == 0x0a && test->sent[0][1] == 0xbc);
    assert(crisp_mcp4725_write(bus, 0x68, 0) == -1);
    assert(crisp_mcp4725_write(bus, 0x63, 4096) == -1 && test->calls == 1);
    test->reply[0] = 0x80;
    test->reply[1] = 0xab;
    test->reply[2] = 0xc0;
    assert(crisp_mcp4725_read(bus, 0x63) == 0xabc && test->send_count == 0 && test->read_count == 3);

    test->reply[0] = 0xda;
    assert(crisp_at24c02_write(bus, 0x57, 0xff, 0xda) == 0 && test->delay == 5);
    assert(test->send_count == 2 && test->sent[2][0] == 0xff && test->sent[2][1] == 0xda);
    assert(crisp_at24c02_read(bus, 0x57, 0xff) == 0xda);
    assert(test->address == 0x57 && test->send_count == 1 && test->read_count == 1);
    assert(crisp_at24c02_read(bus, 0x58, 0xff) == -1);
    assert(crisp_at24c02_write(bus, 0x50, 0x100, 0xda) == -1);
    test->status = -3;
    assert(crisp_at24c02_write(bus, 0x50, 7, 0x42) == -3 && test->delay == 5);
}

static void test_spi(const struct crisp_spi_bus *bus, struct script *test)
{
    static const unsigned char expected[][3] = {
        {12,0,0}, {15,0,0}, {9,0,0}, {11,7,0}, {10,6,0}, {1,0,0}, {2,0,0},
        {3,0,0}, {4,0,0}, {5,0,0}, {6,0,0}, {7,0,0}, {8,0,0}, {12,1,0}
    };

    memset(test, 0, sizeof(*test));
    assert(crisp_max7219_init(bus, 16) == -1 && test->calls == 0);
    assert(crisp_max7219_init(bus, 6) == 0 && test->calls == 14);
    assert(memcmp(test->sent, expected, sizeof(expected)) == 0);
    assert(crisp_max7219_write(bus, 14, 0) == -1);
    assert(crisp_max7219_write(bus, 11, 8) == -1 && test->calls == 14);
    assert(crisp_max7219_write(bus, 8, 0x81) == 0 && test->sent[14][1] == 0x81);
    test->reply[1] = 0x03;
    test->reply[2] = 0xff;
    assert(crisp_mcp3008_read(bus, 7, 1) == 1023);
    assert(test->sent[15][0] == 1 && test->sent[15][1] == 0xf0 && test->sent[15][2] == 0);
    test->reply[1] = 0x02;
    test->reply[2] = 0x01;
    assert(crisp_mcp3008_read(bus, 7, 0) == 513 && test->sent[16][1] == 0x70);
    assert(crisp_mcp3008_read(bus, 8, 1) == -1 && test->calls == 17);
    test->fail_count = 19;
    assert(crisp_max7219_init(bus, 0) == -5 && test->calls == 19);
}

int main(void)
{
    static struct script state;
    static const struct crisp_i2c_bus i2c = {&state, exchange, delay_ms};
    static const struct crisp_spi_bus spi = {&state, transfer};
    test_rtc(&i2c, &state);
    test_calendar(&i2c, &state);
    test_eeprom_blocks(&i2c, &state);
    test_memory_dac(&i2c, &state);
    test_spi(&spi, &state);
    return 0;
}
