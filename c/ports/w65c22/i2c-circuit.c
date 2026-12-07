/* SPDX-License-Identifier: MIT */
#include <crisp/circuit.h>
#include <crisp/hd44780.h>
#include <crisp/w65c22_i2c.h>

static struct crisp_i2c_bus bus;
static struct crisp_i2c_byte_bus bytes;
static struct crisp_hd44780 lcd;
static unsigned char rtc[CRISP_RTC_FIELDS];
static int lcd_ready, rtc_ready;

int crisp_w65c22_i2c_circuit_init(void)
{
    lcd_ready = rtc_ready = 0;
    return crisp_w65c22_i2c_bind(&bus, &bytes);
}

int clcircuit(int service, int a, int b, int c, int d)
{
    int status, temperature;
    if (!bus.exchange || a < 0 || b < 0 || c < 0 || d < 0)
        return CRISP_I2C_GPIO_INVALID;
    switch (service) {
    case CL_CIRCUIT_WAIT:
        return b || c || d ? CRISP_I2C_GPIO_INVALID : bus.delay_ms(bus.context, a);
    case CL_CIRCUIT_LCD_SEEK:
        return !lcd_ready || c || d ? CRISP_I2C_GPIO_INVALID : crisp_hd44780_seek(&lcd, a, b);
    case CL_CIRCUIT_LCD_PUT:
        return !lcd_ready || b || c || d ? CRISP_I2C_GPIO_INVALID : crisp_hd44780_put(&lcd, a);
    case CL_CIRCUIT_LCD_CLEAR:
        return !lcd_ready || a || b || c || d ? CRISP_I2C_GPIO_INVALID : crisp_hd44780_clear(&lcd);
    case CL_CIRCUIT_RTC_FIELD:
        return !rtc_ready || a >= CRISP_RTC_FIELDS || b || c || d ? CRISP_I2C_GPIO_INVALID : rtc[a];
    case CL_CIRCUIT_EEPROM_READ:
    case CL_CIRCUIT_EEPROM_WRITE:
        if (a != 14 * 128 + 15)
            return CRISP_I2C_GPIO_INVALID;
        if (service == CL_CIRCUIT_EEPROM_WRITE)
            return crisp_at24c02_write(&bus, b, c, d);
        return d ? CRISP_I2C_GPIO_INVALID : crisp_at24c02_read(&bus, b, c);
    default:
        if (a != 14 || b != 15)
            return CRISP_I2C_GPIO_INVALID;
    }

    switch (service) {
    case CL_CIRCUIT_PCF_READ:
        return d ? CRISP_I2C_GPIO_INVALID : crisp_pcf8574_read(&bytes, c);
    case CL_CIRCUIT_PCF_WRITE:
        return crisp_pcf8574_write(&bytes, c, d);
    case CL_CIRCUIT_LCD_INIT:
        lcd.bus = &bytes;
        lcd.address = c;
        lcd.backlight = d;
        lcd.delay_ms = bus.delay_ms;
        status = crisp_hd44780_init(&lcd);
        lcd_ready = status == 0;
        return status;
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
}
