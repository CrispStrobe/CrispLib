/* SPDX-License-Identifier: MIT */
/* Include in a board provider that defines SCL and SDA. */
#define CRISP_MEASURE_DAC
#define CRISP_DIGITAL_BITS
#include <crisp/circuit_digital.h>
#include <crisp/circuit_measurements.h>
#include <crisp/circuit.h>
#include <crisp/hd44780.h>
#include <crisp/i2c_gpio.h>

static struct crisp_i2c_bus bus;
static struct crisp_i2c_byte_bus bytes;
static struct crisp_hd44780 lcd;
static unsigned char rtc[CRISP_RTC_FIELDS];
static int lcd_ready, rtc_ready;
#ifdef CRISP_CIRCUIT_EEPROM_BLOCK
static int eeprom_address, eeprom_done;
static unsigned char eeprom_buffer[16];
#endif
#ifndef CRISP_CIRCUIT_EEPROM_BLOCK
static enum crisp_hd44780_geometry lcd_geometry;

#if defined(CRISP_LCD20_EXAMPLE) || defined(CRISP_LCD16_EXAMPLE)
#include "lcd-console.h"
static struct crisp_lcd_console lcd_console;

int crisp_lcd_console_write(const char *text, int length)
{
    return lcd_console_write(&lcd_console, &lcd, text, length);
}
#endif

static int begin_lcd(int address, int backlight, enum crisp_hd44780_geometry geometry)
{
    int status;
#if defined(CRISP_LCD20_EXAMPLE) || defined(CRISP_LCD16_EXAMPLE)
    lcd_console.active = lcd_console.error = 0;
#endif
    lcd.bus = &bytes;
    lcd.address = address;
    lcd.backlight = backlight;
    lcd.delay_ms = bus.delay_ms;
    status = crisp_hd44780_init(&lcd);
    lcd_ready = status == 0;
    lcd_geometry = geometry;
    return status;
}

#endif

int clcircuit(int service, int a, int b, int c, int d)
{
#ifdef CRISP_CIRCUIT_EEPROM_BLOCK
    if (service == CL_CIRCUIT_EEPROM_SAVE || service == CL_CIRCUIT_EEPROM_LOAD)
        eeprom_done = 0;
    if (!bus.exchange || a < 0 || b < 0 || c < 0 || d < 0)
        return CRISP_I2C_GPIO_INVALID;
    switch (service) {
    case CL_CIRCUIT_EEPROM_SELECT:
        if (a != SCL || b != SDA || c < 0x50 || c > 0x57 || d)
            return CRISP_I2C_GPIO_INVALID;
        eeprom_address = c;
        return 0;
    case CL_CIRCUIT_EEPROM_PUT:
        if (a >= (int)sizeof(eeprom_buffer) || b > 255 || c || d)
            return CRISP_I2C_GPIO_INVALID;
        eeprom_buffer[a] = (unsigned char)b;
        return 0;
    case CL_CIRCUIT_EEPROM_GET:
        return a >= (int)sizeof(eeprom_buffer) || b || c || d ?
            CRISP_I2C_GPIO_INVALID : eeprom_buffer[a];
    case CL_CIRCUIT_EEPROM_SAVE:
    case CL_CIRCUIT_EEPROM_LOAD:
        if (b > (int)sizeof(eeprom_buffer) || c || d || !eeprom_address)
            return CRISP_I2C_GPIO_INVALID;
        if (service == CL_CIRCUIT_EEPROM_SAVE)
            return crisp_at24c02_write_block(&bus, eeprom_address, a, eeprom_buffer, b, &eeprom_done);
        return crisp_at24c02_read_block(&bus, eeprom_address, a, eeprom_buffer, b, &eeprom_done);
    case CL_CIRCUIT_EEPROM_COMPLETED:
        return a || b || c || d ? CRISP_I2C_GPIO_INVALID : eeprom_done;
    default:
        return CRISP_I2C_GPIO_INVALID;
    }
#else
    int status, temperature;
    if (!bus.exchange || a < 0 || b < 0 || c < 0 || d < 0)
        return CRISP_I2C_GPIO_INVALID;
    switch (service) {
    case CL_CIRCUIT_DIGITAL_VALUE:
        return crisp_circuit_digital(a, b, c, d);
    case CL_CIRCUIT_WAIT:
        return b || c || d ? CRISP_I2C_GPIO_INVALID : bus.delay_ms(bus.context, a);
#if defined(CRISP_LCD20_EXAMPLE) || defined(CRISP_LCD16_EXAMPLE)
    case CL_CIRCUIT_LCD_STDOUT:
        if (b || c || d || a > 1 || (a && !lcd_ready))
            return CRISP_I2C_GPIO_INVALID;
        return lcd_console_select(&lcd_console, a);
#endif
    case CL_CIRCUIT_LCD_BEGIN:
        if (a != SCL * 128 + SDA || (c != CRISP_LCD_16X2 && c != CRISP_LCD_20X4))
            return CRISP_I2C_GPIO_INVALID;
        return begin_lcd(b, d, (enum crisp_hd44780_geometry)c);
    case CL_CIRCUIT_LCD_SEEK:
        return !lcd_ready || c || d ? CRISP_I2C_GPIO_INVALID :
            crisp_hd44780_seek_geometry(&lcd, lcd_geometry, a, b);
    case CL_CIRCUIT_LCD_PUT:
        return !lcd_ready || b || c || d ? CRISP_I2C_GPIO_INVALID : crisp_hd44780_put(&lcd, a);
    case CL_CIRCUIT_LCD_BACKLIGHT:
        return !lcd_ready || b || c || d ? CRISP_I2C_GPIO_INVALID : crisp_hd44780_backlight(&lcd, a);
    case CL_CIRCUIT_LCD_CLEAR:
        return !lcd_ready || a || b || c || d ? CRISP_I2C_GPIO_INVALID : crisp_hd44780_clear(&lcd);
#ifdef CRISP_CIRCUIT_CALENDAR
    case CL_CIRCUIT_RTC_SELECT:
        return a == SCL && b == SDA && !c && !d ? 0 : CRISP_I2C_GPIO_INVALID;
    case CL_CIRCUIT_RTC_DATETIME:
        if (a > 99 || b > 415 || c > 23 || d > 3839)
            return CRISP_I2C_GPIO_INVALID;
        return crisp_ds3231_set_datetime(&bus, 2000 + a, b / 32,
            b % 32, 0, c, d / 64, d % 64);
#endif
    case CL_CIRCUIT_RTC_FIELD:
        return !rtc_ready || a >= CRISP_RTC_FIELDS || b || c || d ? CRISP_I2C_GPIO_INVALID : rtc[a];
    case CL_CIRCUIT_EEPROM_READ:
    case CL_CIRCUIT_EEPROM_WRITE:
        if (a != SCL * 128 + SDA)
            return CRISP_I2C_GPIO_INVALID;
        if (service == CL_CIRCUIT_EEPROM_WRITE)
            return crisp_at24c02_write(&bus, b, c, d);
        return d ? CRISP_I2C_GPIO_INVALID : crisp_at24c02_read(&bus, b, c);
    case CL_CIRCUIT_DAC_MV:
        if (a != SCL * 128 + SDA) return -1;
        status = crisp_dac_code_mv(c, d);
        if (status < 0) return status;
        return crisp_mcp4725_write(&bus, b, status);
    default:
        if (a != SCL || b != SDA)
            return CRISP_I2C_GPIO_INVALID;
    }

    switch (service) {
    case CL_CIRCUIT_PCF_READ:
        return d ? CRISP_I2C_GPIO_INVALID : crisp_pcf8574_read(&bytes, c);
    case CL_CIRCUIT_PCF_WRITE:
        return crisp_pcf8574_write(&bytes, c, d);
    case CL_CIRCUIT_LCD_INIT:
        return begin_lcd(c, d, CRISP_LCD_16X2);
    case CL_CIRCUIT_RTC_SNAPSHOT:
        if (c || d) return CRISP_I2C_GPIO_INVALID;
        status = crisp_ds3231_snapshot(&bus, rtc);
        rtc_ready = status == 0;
        return status;
    case CL_CIRCUIT_RTC_SET:
        return crisp_ds3231_set_field(&bus, c, d);
    case CL_CIRCUIT_RTC_PROPERTY:
        if (d || c != 1) return CRISP_I2C_GPIO_INVALID;
        status = crisp_ds3231_temperature(&bus, &temperature);
        return status ? status : temperature + 512;
    case CL_CIRCUIT_DAC_WRITE:
        return crisp_mcp4725_write(&bus, c, d);
    case CL_CIRCUIT_DAC_READ:
        return d ? CRISP_I2C_GPIO_INVALID : crisp_mcp4725_read(&bus, c);
    default:
        return CRISP_I2C_GPIO_INVALID;
    }
#endif
}
