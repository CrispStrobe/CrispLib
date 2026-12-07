/* SPDX-License-Identifier: MIT */
/* Include in a board provider that defines SCL and SDA. */
#include <crisp/circuit.h>
#include <crisp/hd44780.h>
#include <crisp/i2c_gpio.h>

static struct crisp_i2c_bus bus;
static struct crisp_i2c_byte_bus bytes;
static struct crisp_hd44780 lcd;
static unsigned char rtc[CRISP_RTC_FIELDS];
static int lcd_ready, rtc_ready;
static enum crisp_hd44780_geometry lcd_geometry;

#ifdef CRISP_LCD20_EXAMPLE
static int lcd_stdout, lcd_stdout_error;

int crisp_lcd_console_write(const char *text, int length)
{
    int i;
    if (!lcd_stdout)
        return 0;
    for (i = 0; i < length && !lcd_stdout_error; ++i) {
        unsigned char octet = (unsigned char)text[i];
        if (octet != '\r' && octet != '\n')
            lcd_stdout_error = crisp_hd44780_put(&lcd, octet);
    }
    return 1;
}
#endif

static int begin_lcd(int address, int backlight, enum crisp_hd44780_geometry geometry)
{
    int status;
#ifdef CRISP_LCD20_EXAMPLE
    lcd_stdout = lcd_stdout_error = 0;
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

int clcircuit(int service, int a, int b, int c, int d)
{
    int status, temperature;
    if (!bus.exchange || a < 0 || b < 0 || c < 0 || d < 0)
        return CRISP_I2C_GPIO_INVALID;
    switch (service) {
    case CL_CIRCUIT_WAIT:
        return b || c || d ? CRISP_I2C_GPIO_INVALID : bus.delay_ms(bus.context, a);
#ifdef CRISP_LCD20_EXAMPLE
    case CL_CIRCUIT_LCD_STDOUT:
        if (b || c || d || a > 1 || (a && !lcd_ready))
            return CRISP_I2C_GPIO_INVALID;
        if (a && !lcd_stdout)
            lcd_stdout_error = 0;
        lcd_stdout = a;
        return a ? 0 : lcd_stdout_error;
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
    case CL_CIRCUIT_LCD_CLEAR:
        return !lcd_ready || a || b || c || d ? CRISP_I2C_GPIO_INVALID : crisp_hd44780_clear(&lcd);
    case CL_CIRCUIT_RTC_FIELD:
        return !rtc_ready || a >= CRISP_RTC_FIELDS || b || c || d ? CRISP_I2C_GPIO_INVALID : rtc[a];
    case CL_CIRCUIT_EEPROM_READ:
    case CL_CIRCUIT_EEPROM_WRITE:
        if (a != SCL * 128 + SDA)
            return CRISP_I2C_GPIO_INVALID;
        if (service == CL_CIRCUIT_EEPROM_WRITE)
            return crisp_at24c02_write(&bus, b, c, d);
        return d ? CRISP_I2C_GPIO_INVALID : crisp_at24c02_read(&bus, b, c);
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
}
