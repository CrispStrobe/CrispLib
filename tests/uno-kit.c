/* SPDX-License-Identifier: MIT */
#include <assert.h>
#include <string.h>
#include "crisp/ds1307.h"
#include "crisp/uno_kit.h"
#include "crisp/hd44780_gpio.h"

struct rtc {
    unsigned char reg[64];
    int exchanges;
    int error;
};

static int exchange(void *context, int address, const unsigned char *tx, int n,
                    unsigned char *rx, int m)
{
    struct rtc *rtc = context;
    assert(address == 0x68 && n >= 1 && tx[0] + n - 1 + m <= 64);
    ++rtc->exchanges;
    if (rtc->error) return rtc->error;
    if (n > 1) memcpy(rtc->reg + tx[0], tx + 1, (size_t)n - 1);
    if (m) memcpy(rx, rtc->reg + tx[0], (size_t)m);
    return 0;
}

struct lcd_trace {
    unsigned char nibble[32];
    int count;
    unsigned long elapsed;
};

static int trace_nibble(void *context, int rs, unsigned char nibble)
{
    struct lcd_trace *trace = context;
    assert(trace->count < (int)sizeof trace->nibble && nibble < 16);
    trace->nibble[trace->count++] = (unsigned char)((rs << 4) | nibble);
    return 0;
}

static void trace_delay(void *context, unsigned int us)
{
    struct lcd_trace *trace = context;
    trace->elapsed += us;
}

static void test_lcd(void)
{
    static const unsigned char init[] = {3, 3, 3, 2, 2, 8, 0, 8, 0, 1, 0, 6, 0, 12};
    struct lcd_trace trace;
    struct crisp_lcd4 lcd = {0, trace_nibble, trace_delay};
    memset(&trace, 0, sizeof trace);
    lcd.context = &trace;
    assert(crisp_lcd4_begin(&lcd) == 0 && trace.elapsed >= 52000UL);
    assert(trace.count == (int)sizeof init && memcmp(trace.nibble, init, sizeof init) == 0);
    assert(crisp_lcd4_cursor(&lcd, 16, 0) == -1 && trace.count == (int)sizeof init);
    assert(crisp_lcd4_cursor(&lcd, 2, 1) == 0 && trace.nibble[14] == 12 && trace.nibble[15] == 2);
    assert(crisp_lcd4_put(&lcd, 'A') == 0 && trace.nibble[16] == 20 && trace.nibble[17] == 17);
}

static void test_sonar_conversion(void)
{
    unsigned long us, mm;
    int expected;
    for (us = 0; us < 28000UL; ++us) {
        mm = (us * 343UL + 1000UL) / 2000UL;
        expected = us && us <= 25000UL && mm >= 20 && mm <= 4000 ? (int)mm : -1;
        assert(crisp_hcsr04_mm(us) == expected);
    }
}

int main(void)
{
    const unsigned char leap[] = {59, 58, 23, 5, 29, 2, 24};
    const unsigned char invalid[] = {0, 0, 0, 4, 29, 2, 25};
    unsigned char out[CRISP_RTC_FIELDS], ram[56], packet[] = {48, 1, 23, 4, 76};
    struct rtc chip;
    struct crisp_i2c_bus i2c = {0, exchange, 0};
    int temperature, humidity;
    test_lcd();
    test_sonar_conversion();
    memset(&chip, 0, sizeof chip);
    i2c.context = &chip;
    assert(crisp_ds1307_set(&i2c, invalid) == -1 && chip.exchanges == 0);
    assert(crisp_ds1307_set(&i2c, leap) == 0 && chip.exchanges == 1);
    assert(chip.reg[0] == 0x59 && chip.reg[4] == 0x29);
    assert(crisp_ds1307_read(&i2c, out) == 0 && memcmp(out, leap, sizeof leap) == 0);
    chip.reg[2] = 0x72;
    assert(crisp_ds1307_read(&i2c, out) == 0 && out[CRISP_RTC_HOURS] == 12);
    chip.reg[2] = 0x52;
    assert(crisp_ds1307_read(&i2c, out) == 0 && out[CRISP_RTC_HOURS] == 0);
    chip.reg[2] = 0x5a;
    assert(crisp_ds1307_read(&i2c, out) == -1 && out[CRISP_RTC_HOURS] == 0);
    assert(crisp_ds1307_set_running(&i2c, 0) == 0 && chip.reg[0] == 0xd9);
    assert(crisp_ds1307_running(&i2c) == 0);
    assert(crisp_ds1307_set_running(&i2c, 1) == 0 && crisp_ds1307_running(&i2c) == 1);
    assert(crisp_ds1307_square_wave(&i2c, CRISP_DS1307_SQUARE_8192_HZ) == 0 && chip.reg[7] == 0x12);
    memset(ram, 0x55, sizeof ram);
    assert(crisp_ds1307_ram_write(&i2c, 0, ram, sizeof ram) == 0 && chip.reg[63] == 0x55);
    assert(crisp_ds1307_ram_read(&i2c, 55, out, 1) == 0 && out[0] == 0x55);
    assert(crisp_ds1307_ram_read(&i2c, 56, out, 1) == -1);
    chip.error = -3;
    assert(crisp_ds1307_running(&i2c) == -3);
    assert(crisp_hcsr04_mm(0) == -1 && crisp_hcsr04_mm(1000) == 172 && crisp_hcsr04_mm(30000) == -1);
    assert(crisp_quadrature_edge(0, 1) == 1 && crisp_quadrature_edge(1, 3) == 1);
    assert(crisp_quadrature_edge(3, 2) == 1 && crisp_quadrature_edge(2, 0) == 1);
    assert(crisp_quadrature_edge(1, 0) == -1 && crisp_quadrature_edge(0, 3) == 0);
    assert(crisp_stepper_coils(0) == 1 && crisp_stepper_coils(7) == 9 && crisp_stepper_coils(8) == 1);
    assert(crisp_dht11_decode(packet, &temperature, &humidity) == 0 && temperature == 234 && humidity == 481);
    packet[4]++;
    assert(crisp_dht11_decode(packet, &temperature, &humidity) == -2 && temperature == 234);
    return 0;
}
