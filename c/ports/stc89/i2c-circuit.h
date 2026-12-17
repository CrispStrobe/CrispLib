/* SPDX-License-Identifier: MIT */
/* Included by gpio-circuit.c. P1.6 and P1.7 use their reset
 * quasi-bidirectional mode with external pull-ups. */
#include <crisp/i2c_gpio.h>

#ifdef CRISP_STC89_MCP4725
#define CRISP_MEASURE_DAC
#include <crisp/circuit_measurements.h>
#endif

#ifdef CRISP_STC89_PCF8574
#define CRISP_DIGITAL_BITS
#include <crisp/circuit_digital.h>
#endif

#define SCL 6
#define SDA 7
#define SCL_MASK 0x40
#define SDA_MASK 0x80

#ifdef CRISP_STC89_FAST_I2C
#include "i2c-frame.h"
#ifdef __SDCC_mcs51
__xdata
#endif
unsigned char crisp_stc89_i2c_frame[CRISP_STC89_I2C_STATUS + 1];
extern void crisp_stc89_i2c_transfer(void);

#ifdef CRISP_STC89_HD44780
int crisp_stc89_lcd_write(int address, int value)
{
    crisp_stc89_i2c_frame[0] = (unsigned char)(address * 2);
    crisp_stc89_i2c_frame[1] = 1;
    crisp_stc89_i2c_frame[2] = 0;
    crisp_stc89_i2c_frame[3] = (unsigned char)value;
    crisp_stc89_i2c_transfer();
    return crisp_stc89_i2c_frame[CRISP_STC89_I2C_STATUS] ? (int)crisp_stc89_i2c_frame[CRISP_STC89_I2C_STATUS] - 256 : 0;
}

int crisp_stc89_i2c_wait(int milliseconds)
{
    return wait_ms(milliseconds);
}
#endif

#ifndef CRISP_STC89_BMP280
int crisp_stc89_i2c_exchange(int address, const unsigned char *output,
    int write_count, unsigned char *input, int read_count)
{
    unsigned char i;
    if (write_count < 0 || write_count > 3 || read_count < 0 || read_count > CRISP_STC89_I2C_READ_LIMIT ||
        (!write_count && !read_count))
        return CRISP_I2C_GPIO_INVALID;
    crisp_stc89_i2c_frame[0] = (unsigned char)(address * 2);
    crisp_stc89_i2c_frame[1] = (unsigned char)write_count;
    crisp_stc89_i2c_frame[2] = (unsigned char)read_count;
    for (i = 0; i < write_count; ++i)
        crisp_stc89_i2c_frame[3 + i] = output[i];
    crisp_stc89_i2c_transfer();
    if (crisp_stc89_i2c_frame[CRISP_STC89_I2C_STATUS])
        return (int)crisp_stc89_i2c_frame[CRISP_STC89_I2C_STATUS] - 256;
    for (i = 0; i < read_count; ++i)
        input[i] = crisp_stc89_i2c_frame[6 + i];
    return 0;
}
#endif
#else
static int raise_clock(void)
{
    unsigned char polls = 200;
    drive(SCL_MASK, 1);
    do {
        if (P1 & SCL_MASK)
            return 0;
    } while (--polls);
    return CRISP_I2C_GPIO_TIMEOUT;
}

static int i2c_start(void)
{
    drive(SDA_MASK, 1);
    if (raise_clock() || !(P1 & SDA_MASK))
        return CRISP_I2C_GPIO_TIMEOUT;
    drive(SDA_MASK, 0);
    drive(SCL_MASK, 0);
    return 0;
}

/* Keep the eight bits and their ACK in one frame on the 8051 stack. */
static int i2c_byte(unsigned char value, unsigned char reading, unsigned char last)
{
    unsigned char bit, polls, sampled, input = 0;
    for (bit = 0; bit < 9; ++bit) {
        drive(SDA_MASK, bit == 8 ? !reading || last : reading || (value & 128));
        drive(SCL_MASK, 1);
        polls = 200;
        while (!(P1 & SCL_MASK))
            if (!--polls)
                return CRISP_I2C_GPIO_TIMEOUT;
        sampled = (P1 & SDA_MASK) != 0;
        drive(SCL_MASK, 0);
        if (bit < 8) {
            input = (unsigned char)((input << 1) | sampled);
            value <<= 1;
        }
    }
    return reading ? input : sampled ? CRISP_I2C_GPIO_NACK : 0;
}

static int i2c_finish(int status)
{
    /* Leave both pins released after STOP, NACK or a held line. */
    if (status != CRISP_I2C_GPIO_TIMEOUT) {
        drive(SDA_MASK, 0);
        if (raise_clock())
            status = CRISP_I2C_GPIO_TIMEOUT;
    }
    drive(SDA_MASK, 1);
    drive(SCL_MASK, 1);
    if ((P1 & (SCL_MASK | SDA_MASK)) != (SCL_MASK | SDA_MASK))
        return CRISP_I2C_GPIO_TIMEOUT;
    return status;
}

#ifdef CRISP_STC89_HD44780
int crisp_stc89_lcd_write(int address, int value)
{
    int status = i2c_start();
    if (!status)
        status = i2c_byte((unsigned char)(address * 2), 0, 0);
    if (!status)
        status = i2c_byte((unsigned char)value, 0, 0);
    return i2c_finish(status);
}

int crisp_stc89_i2c_wait(int milliseconds)
{
    return wait_ms(milliseconds);
}
#else
int crisp_stc89_i2c_exchange(int address, const unsigned char *output,
    int write_count, unsigned char *input, int read_count)
{
    int status = i2c_start();
    if (!status && write_count) {
        status = i2c_byte((unsigned char)(address * 2), 0, 0);
        while (!status && write_count--)
            status = i2c_byte(*output++, 0, 0);
        if (!status && read_count)
            status = i2c_start();
    }
    if (!status && read_count) {
        status = i2c_byte((unsigned char)(address * 2 + 1), 0, 0);
        while (!status && read_count--) {
            int value = i2c_byte(0, 1, read_count == 0);
            if (value < 0)
                status = value;
            else
                *input++ = (unsigned char)value;
        }
    }
    return i2c_finish(status);
}
#endif

#endif

#ifdef CRISP_STC89_I2C_WORKBENCH
#include "i2c-peripheral-workbench.h"
#else
#ifdef CRISP_STC89_PCF8574
static int byte_read(void *context, int address)
{
    unsigned char value;
    int status;
    (void)context;
    status = crisp_stc89_i2c_exchange(address, 0, 0, &value, 1);
    return status ? status : value;
}

static int byte_write(void *context, int address, int value)
{
    unsigned char octet = (unsigned char)value;
    (void)context;
    return crisp_stc89_i2c_exchange(address, &octet, 1, 0, 0);
}

static struct crisp_i2c_byte_bus pcf = {0, byte_write, byte_read};
#elif defined(CRISP_STC89_DS3231) || defined(CRISP_STC89_MCP4725)
int crisp_stc89_i2c_wait(int milliseconds)
{
    return wait_ms(milliseconds);
}

static struct crisp_i2c_bus registers;
#endif

#ifdef CRISP_STC89_DS3231
static unsigned char rtc[CRISP_RTC_FIELDS];
static unsigned char rtc_ready;
#endif

#ifdef CRISP_STC89_HD44780
#include <crisp/hd44780.h>
static struct crisp_hd44780 lcd;
static unsigned char lcd_ready;

#ifdef CRISP_STC89_LCD20
static unsigned char lcd_geometry;
#endif

#ifdef CRISP_STC89_LCD20_CONSOLE
#ifdef CRISP_STC89_ACK_CAPTURE
#include "display-capture.h"
#else
#include "../../core/lcd-console.h"
static struct crisp_lcd_console lcd_console;

int crisp_stc89_lcd_putchar(int octet)
{
    char byte = (char)octet;
    return lcd_console_write(&lcd_console, &lcd, &byte, 1);
}
#endif
#endif

static int lcd_begin(int address, int backlight)
{
    int status;
#ifdef CRISP_STC89_LCD20_CONSOLE
#ifdef CRISP_STC89_ACK_CAPTURE
    (void)end_capture();
#else
    lcd_console.active = lcd_console.error = 0;
#endif
#endif
#ifdef CRISP_STC89_LCD20
    lcd_geometry = CRISP_LCD_16X2;
#endif
    lcd.address = address;
    lcd.backlight = backlight;
    status = crisp_hd44780_init(&lcd);
    lcd_ready = status == 0;
    return status;
}

#ifdef CRISP_STC89_ACK_CAPTURE
void clblcd20begin(int *result, const int *backlight, const int *address, const int *sda, const int *scl)
{
    *result = *scl == SCL && *sda == SDA ? lcd_begin(*address, *backlight) : -1;
}

void clblcd20clear(int *result)
{
    *result = lcd_ready ? crisp_hd44780_clear(&lcd) : -1;
}

void clblcd20cursor(int *result, const int *row, const int *column)
{
    *result = lcd_ready ? crisp_hd44780_seek_geometry(&lcd, CRISP_LCD_20X4, *row, *column) : -1;
}

void clblcdcapture(int *result)
{
    *result = lcd_ready ? 0 : -1;
    if (lcd_ready)
        begin_capture();
}

void clblcdrestore(int *result)
{
    unsigned char i, count = end_capture();
    int status = 0;
    for (i = 0; i < count && !status; ++i)
        status = crisp_hd44780_put(&lcd, crisp_stc89_display_capture[2 + i]);
    *result = status;
}
#endif
#endif

#ifdef CRISP_STC89_OLED_TEXT
#include "i2c-oled-text.h"
#elif defined(CRISP_STC89_BMP280)
#include "i2c-bmp280.h"
#elif defined(CRISP_STC89_SENSOR_WORKBENCH)
#include "i2c-snapshot-workbench.h"
#elif defined(CRISP_STC89_SENSOR)
#include "i2c-snapshot.h"
#elif defined(CRISP_STC89_SPI_WORKBENCH)
#include "spi-i2c-workbench.h"
#elif defined(CRISP_I2C_BH1750_ONLY) || defined(CRISP_I2C_AS5600_ONLY) || defined(CRISP_I2C_OLED_PAGE_ONLY)
#include "i2c-display-sensors.h"
#else
int clcircuit(int service, int a, int b, int c, int d)
{
#ifdef CRISP_STC89_DS3231
    int status, temperature;
#endif
    if (service == CL_CIRCUIT_WAIT)
        return a < 0 || b || c || d ? -1 : wait_ms(a);

#if defined(CRISP_STC89_AT24C02)
    /* Keep the two-byte frame at the dispatch entry. The additional
     * generic register-driver frames exceed ACK BASIC's XRAM budget. */
    if (a == SCL * 128 + SDA && b >= 0x50 && b <= 0x57 && c >= 0 && c <= 255) {
        unsigned char frame[2];
        int status;
        frame[0] = (unsigned char)c;
        if (service == CL_CIRCUIT_EEPROM_WRITE && d >= 0 && d <= 255) {
            frame[1] = (unsigned char)d;
            status = crisp_stc89_i2c_exchange(b, frame, 2, 0, 0);
            return status ? status : wait_ms(5);
        }
        if (service == CL_CIRCUIT_EEPROM_READ && !d) {
            status = crisp_stc89_i2c_exchange(b, frame, 1, frame + 1, 1);
            return status ? status : frame[1];
        }
    }
#else
#ifdef CRISP_STC89_DS3231
    if (service == CL_CIRCUIT_RTC_FIELD)
        return c || d || b || a < 0 || a >= CRISP_RTC_FIELDS || !rtc_ready ? -1 : rtc[a];
#endif
#ifdef CRISP_STC89_HD44780
#ifdef CRISP_STC89_LCD20
    if (service == CL_CIRCUIT_LCD_BEGIN) {
        int result;
        if (a != SCL * 128 + SDA || c != CRISP_LCD_20X4)
            return -1;
        result = lcd_begin(b, d);
        lcd_geometry = CRISP_LCD_20X4;
        return result;
    }
#endif
#if defined(CRISP_STC89_LCD20_CONSOLE) && !defined(CRISP_STC89_ACK_CAPTURE)
    if (service == CL_CIRCUIT_LCD_STDOUT) {
        if ((a != 0 && a != 1) || b || c || d || (a && !lcd_ready))
            return -1;
        return lcd_console_select(&lcd_console, a);
    }
#endif
    if (service == CL_CIRCUIT_LCD_BACKLIGHT)
        return b || c || d || !lcd_ready ? -1 : crisp_hd44780_backlight(&lcd, a);
    if (service == CL_CIRCUIT_LCD_CLEAR)
        return a || b || c || d || !lcd_ready ? -1 : crisp_hd44780_clear(&lcd);
    if (service == CL_CIRCUIT_LCD_SEEK)
#ifdef CRISP_STC89_LCD20
        return c || d || !lcd_ready ? -1 : crisp_hd44780_seek_geometry(&lcd, lcd_geometry, a, b);
#else
        return c || d || !lcd_ready ? -1 : crisp_hd44780_seek(&lcd, a, b);
#endif
    if (service == CL_CIRCUIT_LCD_PUT)
        return b || c || d || !lcd_ready ? -1 : crisp_hd44780_put(&lcd, a);
#endif
#ifdef CRISP_STC89_MCP4725
    if (service == CL_CIRCUIT_DAC_MV) {
        int code;
        if (a != SCL * 128 + SDA) return CRISP_I2C_GPIO_INVALID;
        code = crisp_dac_code_mv(c, d);
        return code < 0 ? code : crisp_mcp4725_write(&registers, b, code);
    }
#endif
#ifdef CRISP_STC89_PCF8574
    if (service == CL_CIRCUIT_DIGITAL_VALUE)
        return crisp_circuit_digital(a, b, c, d);
#endif
    if (a != SCL || b != SDA)
        return CRISP_I2C_GPIO_INVALID;
#ifdef CRISP_STC89_HD44780
    if (service == CL_CIRCUIT_LCD_INIT)
        return lcd_begin(c, d);
#endif
#ifdef CRISP_STC89_DS3231
    if (service == CL_CIRCUIT_RTC_SNAPSHOT && !c && !d) {
        static const unsigned char seconds_register = 0;
        status = crisp_stc89_i2c_exchange(0x68, &seconds_register, 1, rtc, CRISP_RTC_FIELDS);
        if (!status)
            status = crisp_ds3231_decode(rtc);
        rtc_ready = status == 0;
        return status;
    }
    if (service == CL_CIRCUIT_RTC_SET)
        return crisp_ds3231_set_field(&registers, c, d);
    if (service == CL_CIRCUIT_RTC_PROPERTY && !d) {
        if (c == 0) return crisp_ds3231_oscillator_stopped(&registers);
        if (c == 2) return crisp_ds3231_clear_oscillator_flag(&registers);
        if (c == 1) {
            status = crisp_ds3231_temperature(&registers, &temperature);
            return status ? status : temperature + 512;
        }
    }
#endif
#ifdef CRISP_STC89_PCF8574
    if (service == CL_CIRCUIT_PCF_WRITE)
        return crisp_pcf8574_write(&pcf, c, d);
    if (service == CL_CIRCUIT_PCF_READ && !d)
        return crisp_pcf8574_read(&pcf, c);
#endif
#ifdef CRISP_STC89_MCP4725
    if (service == CL_CIRCUIT_DAC_WRITE)
        return crisp_mcp4725_write(&registers, c, d);
    if (service == CL_CIRCUIT_DAC_READ && !d)
        return crisp_mcp4725_read(&registers, c);
#endif
#endif
    return CRISP_I2C_GPIO_INVALID;
}
#endif
#endif
