/* SPDX-License-Identifier: MIT */
#ifndef CRISP_CIRCUIT_H
#define CRISP_CIRCUIT_H

/* Single entrypoint for small language bindings. All operands and results
 * fit in signed 16-bit integers. Unused arguments must be zero. */
enum crisp_circuit_service {
    CL_CIRCUIT_MODE = 1,      /* pin, mode (0=input, 1=output, 2=pull-up) */
    CL_CIRCUIT_WRITE,         /* pin, level */
    CL_CIRCUIT_READ,          /* pin -> 0 or 1 */
    CL_CIRCUIT_WAIT,          /* milliseconds */
    CL_CIRCUIT_DEBOUNCE,      /* state, logical level, threshold -> new state */
    CL_CIRCUIT_PWM,           /* pin, duty, period ms, cycles */
    CL_CIRCUIT_MOTOR,         /* enable, input A, input B, command */
    CL_CIRCUIT_PCF_READ,      /* scl, sda, address -> 0..255 */
    CL_CIRCUIT_PCF_WRITE,     /* scl, sda, address, octet */
    CL_CIRCUIT_LCD_INIT,      /* scl, sda, address, backlight */
    CL_CIRCUIT_LCD_SEEK,      /* row, column */
    CL_CIRCUIT_LCD_PUT,       /* octet */
    CL_CIRCUIT_LCD_CLEAR,
    CL_CIRCUIT_RTC_SNAPSHOT,  /* scl, sda */
    CL_CIRCUIT_RTC_FIELD,     /* index from last successful snapshot */
    CL_CIRCUIT_RTC_SET,       /* scl, sda, field, decimal value */
    CL_CIRCUIT_RTC_PROPERTY,  /* scl, sda, 0=OSF, 1=temp quarters+512, 2=clear OSF */
    CL_CIRCUIT_DAC_WRITE,     /* scl, sda, address, 12-bit code */
    CL_CIRCUIT_DAC_READ,      /* scl, sda, address */
    CL_CIRCUIT_EEPROM_READ,   /* scl*128+sda, address, word */
    CL_CIRCUIT_EEPROM_WRITE,  /* scl*128+sda, address, word, octet */
    CL_CIRCUIT_SPI_PINS,      /* clk, mosi, cs, miso (127=transmit-only) */
    CL_CIRCUIT_MATRIX_INIT,   /* intensity */
    CL_CIRCUIT_MATRIX_WRITE,  /* register, octet */
    CL_CIRCUIT_ADC_READ,      /* channel, single-ended flag */
    CL_CIRCUIT_LIGHT_START,   /* scl, sda, address */
    CL_CIRCUIT_LIGHT_READ,    /* scl, sda, address; cache whole lux */
    CL_CIRCUIT_LIGHT_BYTE,    /* 0=low, 1=high */
    CL_CIRCUIT_ANGLE_READ,    /* scl, sda, selector */
    CL_CIRCUIT_OLED_INIT,     /* scl, sda, address */
    CL_CIRCUIT_OLED_PUT,      /* scl*128+sda, address, page*128+column, octet */
    CL_CIRCUIT_BMP_START,     /* scl, sda, address */
    CL_CIRCUIT_BMP_READ,      /* scl, sda, address; cache compensated sample */
    CL_CIRCUIT_BMP_FIELD,     /* 0=centidegrees+4000, 1=decapascals */
    CL_CIRCUIT_SERVO,         /* pin, high milliseconds, frames */
    CL_CIRCUIT_SENSOR_INIT,   /* scl*128+sda, address, sensor kind, 0 */
    CL_CIRCUIT_SENSOR_READ,   /* scl*128+sda, address, sensor kind, 0 */
    CL_CIRCUIT_SENSOR_BYTE,   /* field, 0=low or 1=high, 0, 0 */
    CL_CIRCUIT_LCD_BEGIN,     /* scl*128+sda, address, geometry, backlight */
    CL_CIRCUIT_LCD_STDOUT,    /* 1=route stdout to LCD, 0=restore and return write status */
    CL_CIRCUIT_L293D_BEGIN,   /* enable, input1, input2, 0 -> motor handle */
    CL_CIRCUIT_L293D_COMMAND, /* motor handle, command, 0, 0 */
    CL_CIRCUIT_OLED_BEGIN,    /* bus, address, 0=SSD1306/1=SH1106, RAM column */
    CL_CIRCUIT_OLED_FILL,     /* ink, 0, 0, 0 */
    CL_CIRCUIT_OLED_GLYPH,    /* x, y, ink, character octet */
    CL_CIRCUIT_OLED_SHOW,     /* 0, 0, 0, 0 */
    CL_CIRCUIT_OLED_CONSOLE,  /* 1, x, y, ink to capture stdout; 0, 0, 0, 0 to restore */
    CL_CIRCUIT_SHIFT595,      /* data, clock, latch, byte */
    CL_CIRCUIT_SHIFT165,      /* data, clock, load */
    CL_CIRCUIT_SEGMENT595,    /* data, clock, latch, hex digit (16 clears) */
    CL_CIRCUIT_KEYPAD4,       /* first row pin, first column pin */
    CL_CIRCUIT_TMP36_MV,     /* MCP3008 channel, reference millivolts */
    CL_CIRCUIT_KEYPAD4_ROWS, /* four ordered row pins */
    CL_CIRCUIT_KEYPAD4_COLS, /* four ordered column pins */
    CL_CIRCUIT_MATRIX_PAIR_INIT, /* near and far intensity */
    CL_CIRCUIT_MATRIX_PAIR_WRITE, /* register, near and far values */
    CL_CIRCUIT_DAC_MV,       /* scl*128+sda, address, target mV, reference mV */
    CL_CIRCUIT_ADC_MV,       /* single-ended channel, reference mV */
    CL_CIRCUIT_LIGHT_LUX_PART, /* 0=thousands of lux, 1=remainder in lux */
    CL_CIRCUIT_INA219_VALUE, /* field selector, shunt resistance in milliohms */
    CL_CIRCUIT_TMP36_DECI_C, /* ADC channel, reference mV */
    CL_CIRCUIT_TMP36_FROM_MV, /* measured millivolts */
    CL_CIRCUIT_SENSOR_VALUE, /* sensor kind, field, view, 0 */
    CL_CIRCUIT_ANGLE_VALUE, /* scl, sda, 0=angle or 1=magnet, software zero */
    CL_CIRCUIT_BMP_VALUE /* signed temperature in tenths of a degree Celsius */,
    CL_CIRCUIT_DIGITAL_VALUE, /* operation, three caller-owned scalar values */
    CL_CIRCUIT_BUTTON_POLL, /* pin, active level, sample threshold, previous state */
    CL_CIRCUIT_SEGMENT595_POINT, /* data, clock, latch, digit * 2 + point */
    CL_CIRCUIT_MATRIX_FILL, /* row mask, 0, 0, 0 */
    CL_CIRCUIT_LCD_BACKLIGHT, /* on, 0, 0, 0 */
    CL_CIRCUIT_OLED_PIXEL, /* x, y, ink, 0 */
    CL_CIRCUIT_RTC_DATETIME, /* year since 2000, month/day, hour, minute/second */
    CL_CIRCUIT_RTC_SELECT, /* scl, sda, 0, 0 */
    CL_CIRCUIT_NRF24_BEGIN, /* ce, rf_channel, payload_size, 0 */
    CL_CIRCUIT_NRF24_CHANNEL, /* rf_channel, 0, 0, 0 */
    CL_CIRCUIT_NRF24_LISTEN, /* enabled (0=stop, 1=start), 0, 0, 0 */
    CL_CIRCUIT_NRF24_SEND, /* octet, no_ack (0=auto-ack, 1=no-ack), 0, 0 */
    CL_CIRCUIT_NRF24_AVAILABLE, /* 0, 0, 0, 0 -> 1 if packet ready, 0 if empty */
    CL_CIRCUIT_NRF24_READ, /* 0, 0, 0, 0 -> received octet 0..255 */
    CL_CIRCUIT_NRF24_CARRIER, /* 0, 0, 0, 0 -> 1 if carrier detected, 0 otherwise */
    CL_CIRCUIT_EEPROM_SELECT, /* scl, sda, address, 0 */
    CL_CIRCUIT_EEPROM_PUT, /* slot, octet, 0, 0 */
    CL_CIRCUIT_EEPROM_GET, /* slot, 0, 0, 0 */
    CL_CIRCUIT_EEPROM_SAVE, /* start, byte count, 0, 0 */
    CL_CIRCUIT_EEPROM_LOAD, /* start, byte count, 0, 0 */
    CL_CIRCUIT_EEPROM_COMPLETED /* 0, 0, 0, 0 */,
    CL_CIRCUIT_DS1307_SELECT, /* scl, sda */
    CL_CIRCUIT_DS1307_SET, /* year since 2000, month*32+day, hour, minute*64+second */
    CL_CIRCUIT_DS1307_SAMPLE, /* scl, sda */
    CL_CIRCUIT_DS1307_FIELD, /* 0..6: clock fields, 7: halt bit */
    CL_CIRCUIT_MCP23017_CONFIGURE, /* packed bus, address, port*256+inputs, pullups */
    CL_CIRCUIT_MCP23017_WRITE, /* packed bus, address, port, levels */
    CL_CIRCUIT_MCP23017_READ, /* packed bus, address, port */
    CL_CIRCUIT_I2C_MEASURE_CONTROL, /* packed bus, address, device, start flag */
    CL_CIRCUIT_I2C_MEASURE_SAMPLE, /* packed bus, address, device */
    CL_CIRCUIT_I2C_MEASURE_VALUE /* device, field */
};

int clcircuit(int service, int a, int b, int c, int d);

#endif
