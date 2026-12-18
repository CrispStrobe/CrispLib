/* SPDX-License-Identifier: MIT */
#include <stdio.h>
#include <string.h>
#include "i2c-pins.h"

int crisp_stm32f030_circuit_init(void)
{
    STM32_GPIO_CLOCK |= STM32_GPIO_CLOCK_MASK;
    STM32_TIMER_CLOCK |= STM32_TIMER_CLOCK_MASK;
    GPIO_SET_RESET = PIN(SCL + 16) | PIN(SDA + 16);
    output(SCL, 0);
    output(SDA, 0);
    return 0;
}

static int exercise(const struct crisp_i2c_bus *bus)
{
    static const unsigned char expected_clock[] = {59, 59, 23, 4, 28, 2, 24};
    static const unsigned char data[] = {10,11,12,13,14,15,16,17,18,19,20};
    unsigned char clock[7], before, after, got[11];
    int done, result;
    result = crisp_ds3231_set_datetime(bus, 2023, 2, 29, 4, 23, 59, 59);
    if (result != -1) return 1;
    result = crisp_ds3231_set_datetime(bus, 2024, 2, 28, 4, 23, 59, 59);
    if (result) return 2;
    if (crisp_ds3231_snapshot(bus, clock) || memcmp(clock, expected_clock, 7)) return 3;
    if (bus->delay_ms(bus->context, 1010)) return 4;
    if (crisp_ds3231_snapshot(bus, clock) ||
        clock[0] || clock[1] || clock[2] || clock[3] != 5 || clock[4] != 29 || clock[5] != 2 || clock[6] != 24)
        return 5;
    if (crisp_at24c02_read_block(bus, 0x50, 6, &before, 1, &done) || done != 1) return 6;
    if (crisp_at24c02_read_block(bus, 0x50, 18, &after, 1, &done) || done != 1) return 7;
    result = crisp_at24c02_write_block(bus, 0x50, 7, data, sizeof(data), &done);
    if (result || done != sizeof(data))
        return 8;
    if (crisp_at24c02_read_block(bus, 0x50, 7, got, sizeof(got), &done) ||
        done != sizeof(got) || memcmp(got, data, sizeof(data))) return 9;
    if (crisp_at24c02_read(bus, 0x50, 6) != before || crisp_at24c02_read(bus, 0x50, 18) != after)
        return 10;
    if (crisp_at24c02_write_block(bus, 0x50, 253, data, 3, &done) || done != 3) return 11;
    if (crisp_at24c02_read_block(bus, 0x50, 253, got, 3, &done) || done != 3 || memcmp(got, data, 3))
        return 12;
    if (crisp_at24c02_write_block(bus, 0x51, 7, data, 3, &done) || done != 3 ||
        crisp_at24c02_read(bus, 0x51, 7) != 255) return 13;
    if (crisp_at24c02_read_block(bus, 0x52, 0, got, 1, &done) != -3 || done != 0) return 14;
    return 0;
}

int crisp_stm32_program(void)
{
    struct crisp_i2c_bus bus;
    struct crisp_i2c_byte_bus bytes;
    int result = bind_i2c(&bus, &bytes);
    if (!result) result = exercise(&bus);
    if (result) printf("CLOCK STORAGE FAILED %d\n", result);
    else puts("CLOCK STORAGE OK");
    return result;
}
