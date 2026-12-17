/* SPDX-License-Identifier: MIT */
/* The 8 KiB workbench needs only the public calls listed by its build
 * profile. Reuse the LCD driver and share one scratch frame for the
 * expander, DAC, seconds register and EEPROM transactions. */
#define CRISP_MEASURE_DAC
#define CRISP_DIGITAL_BITS
#include <crisp/circuit_digital.h>
#include <crisp/circuit_measurements.h>
#include <crisp/hd44780.h>

static struct crisp_hd44780 lcd;
static unsigned char lcd_ready;
static unsigned char seconds_valid, seconds;
static unsigned char data[7];

static int registers(int address, unsigned char reg, unsigned char count)
{
    data[0] = reg;
    return crisp_stc89_i2c_exchange(address, data, 1, data, count);
}

static int write_pair(int address, unsigned char first, unsigned char second)
{
    data[0] = first;
    data[1] = second;
    return crisp_stc89_i2c_exchange(address, data, 2, 0, 0);
}

int clcircuit(int service, int a, int b, int c, int d)
{
    int status;
    switch (service) {
    case CL_CIRCUIT_DIGITAL_VALUE:
        return crisp_circuit_digital(a, b, c, d);
    case CL_CIRCUIT_WAIT:
        return a < 0 || b || c || d ? -1 : wait_ms(a);
    case CL_CIRCUIT_LCD_SEEK:
        return c || d || !lcd_ready ? -1 : crisp_hd44780_seek(&lcd, a, b);
    case CL_CIRCUIT_LCD_PUT:
        return b || c || d || !lcd_ready ? -1 : crisp_hd44780_put(&lcd, a);
    case CL_CIRCUIT_RTC_FIELD:
        return a || b || c || d || !seconds_valid ? -1 : seconds;
    case CL_CIRCUIT_EEPROM_WRITE:
    case CL_CIRCUIT_EEPROM_READ:
        if (a != SCL * 128 + SDA || b < 0x50 || b > 0x57 || c < 0 || c > 255 || d < 0 || d > 255)
            return -1;
        if (service == CL_CIRCUIT_EEPROM_READ) {
            if (d) return -1;
            status = registers(b, (unsigned char)c, 1);
            return status ? status : data[0];
        }
        status = write_pair(b, (unsigned char)c, (unsigned char)d);
        return status ? status : wait_ms(5);
    }
    if (a != SCL || b != SDA)
        return -1;

    switch (service) {
    case CL_CIRCUIT_LCD_INIT:
        lcd.address = c;
        lcd.backlight = d;
        status = crisp_hd44780_init(&lcd);
        lcd_ready = status == 0;
        return status;
    case CL_CIRCUIT_PCF_WRITE:
    case CL_CIRCUIT_PCF_READ:
        if ((c & ~7) != 0x20 && (c & ~7) != 0x38) return -1;
        if (service == CL_CIRCUIT_PCF_WRITE)
            return d < 0 || d > 255 ? -1 : crisp_stc89_lcd_write(c, d);
        if (d) return -1;
        status = crisp_stc89_i2c_exchange(c, 0, 0, data, 1);
        return status ? status : data[0];
    case CL_CIRCUIT_RTC_SET:
        if (c || d < 0 || d > 59) return -1;
        return write_pair(0x68, 0, (unsigned char)(d / 10 * 16 + d % 10));
    case CL_CIRCUIT_RTC_SNAPSHOT:
        if (c || d) return -1;
        seconds_valid = 0;
        status = registers(0x68, 0, 7);
        if (status) return status;
        data[0] &= 0x7f;
        if ((data[0] & 15) > 9 || data[0] >= 0x60) return -1;
        seconds = (unsigned char)((data[0] >> 4) * 10 + (data[0] & 15));
        seconds_valid = 1;
        return 0;
    case CL_CIRCUIT_DAC_MV:
        if (a != SCL * 128 + SDA || b < 0x60 || b > 0x67) return -1;
        status = crisp_dac_code_mv(c, d);
        if (status < 0) return status;
        return write_pair(b, (unsigned char)(status >> 8), (unsigned char)status);
    case CL_CIRCUIT_DAC_WRITE:
    case CL_CIRCUIT_DAC_READ:
        if (c < 0x60 || c > 0x67) return -1;
        if (service == CL_CIRCUIT_DAC_WRITE)
            return d < 0 || d > 4095 ? -1 : write_pair(c, (unsigned char)(d >> 8), (unsigned char)d);
        if (d) return -1;
        status = crisp_stc89_i2c_exchange(c, 0, 0, data, 3);
        return status ? status : data[1] * 16 + (data[2] >> 4);
    }
    return -1;
}
