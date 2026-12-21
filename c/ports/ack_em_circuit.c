/* SPDX-License-Identifier: MIT */
#define CRISP_DIGITAL_BITS
#define CRISP_DIGITAL_BUTTON
#define CRISP_DIGITAL_KEYS
#include <crisp/circuit_digital.h>
#include <fcntl.h>
#include <stdio.h>
#include <unistd.h>
#include <crisp/circuit.h>
#include <crisp/l293d_circuit.h>
#include <crisp/circuit_devices.h>
#define CRISP_MEASURE_ADC
#define CRISP_MEASURE_DAC
#define CRISP_MEASURE_LIGHT
#define CRISP_MEASURE_ANGLE
#define CRISP_MEASURE_BMP280
#include <crisp/circuit_gadgets.h>
#include <crisp/gpio.h>
#include <crisp/hd44780.h>
#include <crisp/i2c_peripherals.h>
#include <crisp/i2c_sensors.h>
#include <crisp/nrf24.h>
#include <crisp/spi_peripherals.h>
#include <crisp/ssd1306_canvas.h>
#include <crisp/i2c_device_circuit.h>

enum wire_operation {
    WIRE_MODE = 1, WIRE_WRITE, WIRE_READ, WIRE_WAIT, WIRE_I2C_READ, WIRE_I2C_WRITE,
    WIRE_I2C_TRANSFER, WIRE_SPI_TRANSFER, WIRE_SERIAL_RESULT
};

enum { INVALID = -1, UNAVAILABLE = -5 };
static int descriptor = -1;
static int lcd_stdout, lcd_stdout_error;

static void put16(unsigned char *bytes, unsigned v)
{
    bytes[0] = (unsigned char)v;
    bytes[1] = (unsigned char)(v >> 8);
}

static int request(int operation, unsigned a, unsigned b, unsigned c, unsigned d)
{
    unsigned char packet[10], reply[2];
    unsigned value;

    if (descriptor < 0)
        descriptor = open("/dev/bw-circuit", O_RDWR);
    if (descriptor < 0)
        return UNAVAILABLE;
    packet[0] = 1;
    packet[1] = (unsigned char)operation;
    put16(packet + 2, a);
    put16(packet + 4, b);
    put16(packet + 6, c);
    put16(packet + 8, d);
    if (write(descriptor, packet, sizeof packet) != sizeof packet ||
        read(descriptor, reply, sizeof reply) != sizeof reply)
        return UNAVAILABLE;
    value = (unsigned)reply[0] | ((unsigned)reply[1] << 8);
    return value <= 32767U ? (int)value : -1 - (int)(65535U - value);
}

static int write_pin(int pin, int level)
{
    return request(WIRE_WRITE, pin, level, 0, 0);
}

static int wait_ms(int milliseconds)
{
    return request(WIRE_WAIT, milliseconds, 0, 0, 0);
}

static int pulse_train(int pin, int duty, int period, int cycles)
{
    int high = crisp_gpio_pwm_on_ms(period, duty);
    int status, cycle;
    if (high < 0 || cycles < 1 || cycles > 32767 / period)
        return INVALID;

    if (high == 0 || high == period) {
        status = write_pin(pin, high != 0);
        if (!status)
            status = wait_ms(period * cycles);
        if (!high)
            return status;
        if (!status)
            return write_pin(pin, 0);
        (void)write_pin(pin, 0);
        return status;
    }

    for (cycle = 0; cycle < cycles; ++cycle) {
        status = write_pin(pin, 1);
        if (!status)
            status = wait_ms(high);
        if (status) {
            (void)write_pin(pin, 0);
            return status;
        }
        status = write_pin(pin, 0);
        if (!status)
            status = wait_ms(period - high);
        if (status)
            return status;
    }
    return 0;
}

static int motor(int enable, int first, int second, int command)
{
    int levels = crisp_motor_levels(command);
    int status;
    if (levels < 0 || enable == first || enable == second || first == second)
        return INVALID;

    status = write_pin(enable, 0);
    if (!status)
        status = write_pin(first, (levels / 2) % 2);
    if (!status)
        status = write_pin(second, levels % 2);
    if (!status && levels >= 4)
        status = write_pin(enable, 1);
    return status;
}

struct pin_pair { int scl, sda; };

static int i2c_write(void *context, int address, int octet)
{
    const struct pin_pair *pins = context;
    return request(WIRE_I2C_WRITE, pins->scl, pins->sda, address, octet);
}

static int i2c_read(void *context, int address)
{
    const struct pin_pair *pins = context;
    return request(WIRE_I2C_READ, pins->scl, pins->sda, address, 0);
}

static int i2c_delay(void *context, int milliseconds)
{
    (void)context;
    return wait_ms(milliseconds);
}

static struct pin_pair lcd_pins;
static const struct crisp_i2c_byte_bus lcd_bus = {&lcd_pins, i2c_write, i2c_read};
static struct crisp_hd44780 lcd = {&lcd_bus, 0, 0, i2c_delay};
static int lcd_ready;
static enum crisp_hd44780_geometry lcd_geometry;
static struct pin_pair oled_pins;
static struct crisp_ssd1306_canvas oled;
static int oled_stdout, oled_x, oled_y, oled_ink;

static int read_serial_reply(unsigned char *input, int count)
{
    int i, byte;
    for (i = 0; i < count; ++i) {
        byte = request(WIRE_SERIAL_RESULT, i, 0, 0, 0);
        if (byte < 0 || byte > 255)
            return byte < 0 ? byte : UNAVAILABLE;
        input[i] = (unsigned char)byte;
    }
    return 0;
}

enum i2c_frame_operation {
    I2C_FRAME_BEGIN = 256, I2C_FRAME_PAIR, I2C_FRAME_OCTET, I2C_FRAME_COMMIT
};

static int i2c_extended_write(int pins, int address, const unsigned char *output,
    int write_count, int read_count)
{
    int i, status;
    status = request(WIRE_I2C_TRANSFER, pins, I2C_FRAME_BEGIN,
        address * 256U + write_count * 16U + read_count, 0);
    for (i = 0; !status && i + 1 < write_count; i += 2)
        status = request(WIRE_I2C_TRANSFER, pins, I2C_FRAME_PAIR,
            output[i] * 256U + output[i + 1], 0);
    if (!status && i < write_count)
        status = request(WIRE_I2C_TRANSFER, pins, I2C_FRAME_OCTET, output[i], 0);
    return status ? status : request(WIRE_I2C_TRANSFER, pins, I2C_FRAME_COMMIT, 0, 0);
}

static int i2c_exchange(void *context, int address, const unsigned char *output,
    int write_count, unsigned char *input, int read_count)
{
    const struct pin_pair *pins = context;
    int bus, status;
    unsigned first = 0, second = 0;
    if (pins->scl > 127 || pins->sda > 127 || pins->scl == pins->sda ||
        address < 8 || address > 119 || write_count < 0 || write_count > 9 ||
        read_count < 0 || read_count > 15 ||
        (write_count && !output) || (read_count && !input))
        return INVALID;
    bus = pins->scl * 128 + pins->sda;
    if (write_count > 3 || (!write_count && !read_count)) {
        status = i2c_extended_write(bus, address, output, write_count, read_count);
        return status ? status : read_serial_reply(input, read_count);
    }
    if (write_count) first = output[0];
    if (write_count > 1) second = output[1];
    if (write_count == 3) {
        first = first * 256U + second;
        second = output[2];
    }
    status = request(WIRE_I2C_TRANSFER, bus,
        address * 64 + write_count * 16 + read_count, first, second);
    return status ? status : read_serial_reply(input, read_count);
}

static struct pin_pair eeprom_pins;
static int eeprom_address, eeprom_done;
static unsigned char eeprom_buffer[16];
static const struct crisp_i2c_bus eeprom_bus = {&eeprom_pins, i2c_exchange, i2c_delay};

static const struct crisp_i2c_bus oled_bus = {&oled_pins, i2c_exchange, i2c_delay};

struct spi_pins { int clock, data, select, receive; };
static struct spi_pins selected_spi;
static int spi_ready;
static unsigned char rtc_fields[CRISP_RTC_FIELDS];
static int rtc_ready, rtc_bus_ready;
static struct pin_pair rtc_pins;
static unsigned lux;
static int lux_ready;
static struct crisp_bmp280_sample bmp;
static int bmp_ready;
static struct crisp_sensor_sample sensors;
static struct i2c_device_state i2c_devices;
static struct crisp_nrf24_radio nrf24_radio;
static int nrf24_ce_pin = -1;
static int nrf24_ready;

static int nrf24_set_ce(void *context, int level)
{
    int status;
    (void)context;
    if (nrf24_ce_pin < 0)
        return INVALID;
    status = write_pin(nrf24_ce_pin, level ? 1 : 0);
    if (!status && level) {
        status = wait_ms(1);
        if (status)
            (void)write_pin(nrf24_ce_pin, 0);
    }
    return status;
}

static int spi_transfer(void *context, const unsigned char *output, unsigned char *input, int count)
{
    const struct spi_pins *pins = context;
    int status;
    if (!spi_ready || !output || (input && pins->receive == 127))
        return INVALID;
    if (count == 1) {
        status = request(WIRE_SPI_TRANSFER, pins->clock * 128 + pins->data,
            pins->select * 128 + pins->receive,
            (unsigned)output[0] * 256U + 0xFFU, 256);
        return status || !input ? status : read_serial_reply(input, 1);
    }
    if (count == 4 && !input && pins->receive == 127 && output[0] == output[2] && output[0] < 16)
        return request(WIRE_SPI_TRANSFER, pins->clock * 128 + pins->data,
            pins->select * 128 + pins->receive, (unsigned)output[0] * 256U + output[1],
            512 + output[3]);
    if (count != 2 && count != 3)
        return INVALID;
    status = request(WIRE_SPI_TRANSFER, pins->clock * 128 + pins->data,
        pins->select * 128 + pins->receive,
        (unsigned)output[0] * 256U + output[1], count == 3 ? output[2] : 256);
    return status || !input ? status : read_serial_reply(input, count);
}

static const struct crisp_spi_bus spi_bus = {&selected_spi, spi_transfer};

static int select_spi(int clk, int mosi, int cs, int miso)
{
    if (clk >= 127 || mosi >= 127 || cs >= 127 || miso > 127 ||
        clk == mosi || clk == cs || mosi == cs || miso == clk || miso == mosi || miso == cs)
        return INVALID;
    selected_spi.clock = clk;
    selected_spi.data = mosi;
    selected_spi.select = cs;
    selected_spi.receive = miso;
    spi_ready = 1;
    return 0;
}

int clcircuit(int service, int a, int b, int c, int d)
{
    struct pin_pair pins;
    struct crisp_i2c_byte_bus bus;
    struct crisp_i2c_bus extended;
    int status, temperature;
    unsigned char octet;

    if (service == CL_CIRCUIT_TMP36_FROM_MV)
        return crisp_gpio_peripheral_service(service, a, b, c, d);
    if (service == CL_CIRCUIT_SENSOR_INIT || service == CL_CIRCUIT_SENSOR_READ)
        sensors.count = 0;
    if (service == CL_CIRCUIT_EEPROM_SAVE || service == CL_CIRCUIT_EEPROM_LOAD)
        eeprom_done = 0;
    /* Narrow values before marshalling, even when the guest has wide ints. */
    if (a < 0 || a > 32767 || b < 0 || b > 32767 || c < 0 || c > 32767 || d < 0 || d > 32767)
        return service == CL_CIRCUIT_BMP_VALUE ||
            (service == CL_CIRCUIT_SENSOR_VALUE && a == CRISP_SENSOR_MPU6050) ?
            CRISP_MEASUREMENT_UNAVAILABLE : INVALID;

    pins.scl = a;
    pins.sda = b;
    extended.context = &pins;
    extended.exchange = i2c_exchange;
    extended.delay_ms = i2c_delay;
    switch (service) {
    case CL_CIRCUIT_DIGITAL_VALUE:
        return crisp_circuit_digital(a, b, c, d);
    case CL_CIRCUIT_SHIFT595:
    case CL_CIRCUIT_SHIFT165:
    case CL_CIRCUIT_SEGMENT595:
    case CL_CIRCUIT_SEGMENT595_POINT:
    case CL_CIRCUIT_KEYPAD4:
    case CL_CIRCUIT_TMP36_DECI_C:
    case CL_CIRCUIT_TMP36_MV:
        return crisp_gpio_peripheral_service(service, a, b, c, d);
    case CL_CIRCUIT_MODE: return c || d ? INVALID : request(WIRE_MODE, a, b, 0, 0);
    case CL_CIRCUIT_WRITE: return c || d ? INVALID : write_pin(a, b);
    case CL_CIRCUIT_READ: return b || c || d ? INVALID : request(WIRE_READ, a, 0, 0, 0);
    case CL_CIRCUIT_WAIT: return b || c || d ? INVALID : wait_ms(a);
    case CL_CIRCUIT_BUTTON_POLL:
        return crisp_gpio_button_poll(request(WIRE_READ, a, 0, 0, 0), b, c, d);
    case CL_CIRCUIT_DEBOUNCE: return d ? INVALID : crisp_gpio_debounce(a, b, c);
    case CL_CIRCUIT_PWM: return pulse_train(a, b, c, d);
    case CL_CIRCUIT_MOTOR: return motor(a, b, c, d);
    case CL_CIRCUIT_L293D_BEGIN: return d ? INVALID : crisp_l293d_begin(a, b, c);
    case CL_CIRCUIT_L293D_COMMAND: return c || d ? INVALID : crisp_l293d_command(a, b);
    case CL_CIRCUIT_PCF_READ:
    case CL_CIRCUIT_PCF_WRITE:
        bus.context = &pins;
        bus.write_byte = i2c_write;
        bus.read_byte = i2c_read;
        if (service == CL_CIRCUIT_PCF_WRITE)
            return crisp_pcf8574_write(&bus, c, d);
        return d ? INVALID : crisp_pcf8574_read(&bus, c);
    case CL_CIRCUIT_LCD_INIT:
    case CL_CIRCUIT_LCD_BEGIN:
        lcd_ready = 0;
        lcd_stdout = 0;
        if (service == CL_CIRCUIT_LCD_BEGIN && (a > 16383 || c > 1))
            return INVALID;
        lcd_geometry = service == CL_CIRCUIT_LCD_INIT || c == 0 ? CRISP_LCD_16X2 : CRISP_LCD_20X4;
        lcd_pins.scl = service == CL_CIRCUIT_LCD_INIT ? a : a / 128;
        lcd_pins.sda = service == CL_CIRCUIT_LCD_INIT ? b : a % 128;
        lcd.address = service == CL_CIRCUIT_LCD_INIT ? c : b;
        lcd.backlight = d;
        status = crisp_hd44780_init(&lcd);
        lcd_ready = status == 0;
        return status;
    case CL_CIRCUIT_LCD_BACKLIGHT:
        return !lcd_ready || b || c || d ? INVALID : crisp_hd44780_backlight(&lcd, a);
    case CL_CIRCUIT_LCD_SEEK:
        return !lcd_ready || c || d ? INVALID : crisp_hd44780_seek_geometry(&lcd, lcd_geometry, a, b);
    case CL_CIRCUIT_LCD_PUT:
        return !lcd_ready || b || c || d ? INVALID : crisp_hd44780_put(&lcd, a);
    case CL_CIRCUIT_LCD_CLEAR:
        return !lcd_ready || a || b || c || d ? INVALID : crisp_hd44780_clear(&lcd);
    case CL_CIRCUIT_LCD_STDOUT:
        if (b || c || d || a > 1 || (a && (!lcd_ready || oled_stdout))) return INVALID;
        if (a)
            lcd_stdout_error = 0;
        lcd_stdout = a;
        return lcd_stdout_error;
    case CL_CIRCUIT_DS1307_SELECT:
        i2c_devices.rtc_selected = 0;
        if (a > 127 || b > 127 || a == b || c || d) return INVALID;
        i2c_devices.rtc_scl = a;
        i2c_devices.rtc_sda = b;
        i2c_devices.rtc_selected = 1;
        return 0;
    case CL_CIRCUIT_DS1307_SET:
        i2c_devices.rtc_ready = 0;
        if (!i2c_devices.rtc_selected || a > 99 || b > 415 || c > 23 || d > 3839)
            return INVALID;
        pins.scl = i2c_devices.rtc_scl;
        pins.sda = i2c_devices.rtc_sda;
        return crisp_ds1307_set_datetime(&extended, 2000 + a, b / 32, b % 32, 0, c, d / 64, d % 64);
    case CL_CIRCUIT_DS1307_SAMPLE:
        i2c_devices.rtc_ready = 0;
        if (c || d) return INVALID;
        status = crisp_ds1307_read(&extended, &i2c_devices.rtc);
        i2c_devices.rtc_ready = status == 0;
        return status;
    case CL_CIRCUIT_DS1307_FIELD:
        if (!i2c_devices.rtc_ready || a > CRISP_RTC_FIELDS || b || c || d) return INVALID;
        return a == CRISP_RTC_FIELDS ? i2c_devices.rtc.halted : i2c_devices.rtc.fields[a];
    case CL_CIRCUIT_MCP23017_CONFIGURE:
    case CL_CIRCUIT_MCP23017_WRITE:
    case CL_CIRCUIT_MCP23017_READ:
        if (a > 16383) return INVALID;
        pins.scl = a / 128;
        pins.sda = a % 128;
        if (service == CL_CIRCUIT_MCP23017_CONFIGURE)
            return crisp_mcp23017_configure_port(&extended, b, c / 256, c % 256, d);
        if (service == CL_CIRCUIT_MCP23017_WRITE)
            return crisp_mcp23017_write_port(&extended, b, c, d);
        return d ? INVALID : crisp_mcp23017_read_port(&extended, b, c);
    case CL_CIRCUIT_I2C_MEASURE_CONTROL:
    case CL_CIRCUIT_I2C_MEASURE_SAMPLE:
        if (a > 16383) return INVALID;
        pins.scl = a / 128;
        pins.sda = a % 128;
        return i2c_device_measure(&i2c_devices, &extended, service, b, c, d);
    case CL_CIRCUIT_I2C_MEASURE_VALUE:
        return c || d ? INVALID : i2c_device_value(&i2c_devices, a, b);
    case CL_CIRCUIT_RTC_SELECT:
        if (a > 127 || b > 127 || a == b || c || d) return INVALID;
        rtc_pins = pins;
        rtc_bus_ready = 1;
        return 0;
    case CL_CIRCUIT_RTC_DATETIME:
        if (!rtc_bus_ready || a > 99 || b > 415 || c > 23 || d > 3839)
            return INVALID;
        extended.context = &rtc_pins;
        return crisp_ds3231_set_datetime(&extended, 2000 + a, b / 32,
            b % 32, 0, c, d / 64, d % 64);
    case CL_CIRCUIT_RTC_SNAPSHOT:
        if (c || d) return INVALID;
        status = crisp_ds3231_snapshot(&extended, rtc_fields);
        rtc_ready = status == 0;
        return status;
    case CL_CIRCUIT_RTC_FIELD:
        return !rtc_ready || a >= CRISP_RTC_FIELDS || b || c || d ? INVALID : rtc_fields[a];
    case CL_CIRCUIT_RTC_SET:
        return crisp_ds3231_set_field(&extended, c, d);
    case CL_CIRCUIT_RTC_PROPERTY:
        if (d || c > 2) return INVALID;
        if (c == 0) return crisp_ds3231_oscillator_stopped(&extended);
        if (c == 2) return crisp_ds3231_clear_oscillator_flag(&extended);
        status = crisp_ds3231_temperature(&extended, &temperature);
        return status ? status : temperature + 512;
    case CL_CIRCUIT_DAC_MV:
        if (a > 16383) return -1;
        status = crisp_dac_code_mv(c, d);
        if (status < 0) return status;
        pins.scl = a / 128;
        pins.sda = a % 128;
        return crisp_mcp4725_write(&extended, b, status);
    case CL_CIRCUIT_DAC_WRITE:
        return crisp_mcp4725_write(&extended, c, d);
    case CL_CIRCUIT_DAC_READ:
        return d ? INVALID : crisp_mcp4725_read(&extended, c);
    case CL_CIRCUIT_EEPROM_READ:
    case CL_CIRCUIT_EEPROM_WRITE:
        pins.scl = a / 128;
        pins.sda = a % 128;
        if (service == CL_CIRCUIT_EEPROM_WRITE)
            return crisp_at24c02_write(&extended, b, c, d);
        return d ? INVALID : crisp_at24c02_read(&extended, b, c);
    case CL_CIRCUIT_EEPROM_SELECT:
        if (a > 127 || b > 127 || a == b || c < 0x50 || c > 0x57 || d)
            return INVALID;
        eeprom_pins.scl = a;
        eeprom_pins.sda = b;
        eeprom_address = c;
        return 0;
    case CL_CIRCUIT_EEPROM_PUT:
        if (a >= (int)sizeof(eeprom_buffer) || b > 255 || c || d)
            return INVALID;
        eeprom_buffer[a] = (unsigned char)b;
        return 0;
    case CL_CIRCUIT_EEPROM_GET:
        return a >= (int)sizeof(eeprom_buffer) || b || c || d ? INVALID : eeprom_buffer[a];
    case CL_CIRCUIT_EEPROM_SAVE:
    case CL_CIRCUIT_EEPROM_LOAD:
        if (b > (int)sizeof(eeprom_buffer) || c || d || !eeprom_address)
            return INVALID;
        if (service == CL_CIRCUIT_EEPROM_SAVE)
            return crisp_at24c02_write_block(&eeprom_bus, eeprom_address, a, eeprom_buffer, b, &eeprom_done);
        return crisp_at24c02_read_block(&eeprom_bus, eeprom_address, a, eeprom_buffer, b, &eeprom_done);
    case CL_CIRCUIT_EEPROM_COMPLETED:
        return a || b || c || d ? INVALID : eeprom_done;
    case CL_CIRCUIT_SPI_PINS:
        return select_spi(a, b, c, d);
    case CL_CIRCUIT_MATRIX_INIT:
        return b || c || d ? INVALID : crisp_max7219_init(&spi_bus, a);
    case CL_CIRCUIT_MATRIX_FILL:
        return b || c || d ? INVALID : crisp_max7219_fill(&spi_bus, a);
    case CL_CIRCUIT_MATRIX_WRITE:
        return c || d ? INVALID : crisp_max7219_write(&spi_bus, a, b);
    case CL_CIRCUIT_MATRIX_PAIR_INIT:
        return c || d ? INVALID : crisp_max7219_pair_init(&spi_bus, a, b);
    case CL_CIRCUIT_MATRIX_PAIR_WRITE:
        return d ? INVALID : crisp_max7219_pair_write(&spi_bus, a, b, c);
    case CL_CIRCUIT_ADC_MV:
        if (b < 1 || b > 5500 || c || d) return -1;
        return crisp_adc_scale_mv(crisp_mcp3008_read(&spi_bus, a, 1), b);
    case CL_CIRCUIT_ADC_READ:
        return c || d ? INVALID : crisp_mcp3008_read(&spi_bus, a, b);
    case CL_CIRCUIT_LIGHT_START:
        return d ? INVALID : crisp_bh1750_start(&extended, c);
    case CL_CIRCUIT_LIGHT_READ:
        lux_ready = 0;
        if (d) return INVALID;
        status = crisp_bh1750_lux(&extended, c, &lux);
        lux_ready = status == 0;
        return status;
    case CL_CIRCUIT_LIGHT_LUX_PART:
        return crisp_circuit_lux_part(lux, lux_ready, a, b, c, d);
    case CL_CIRCUIT_LIGHT_BYTE:
        return !lux_ready || a > 1 || b || c || d ? INVALID :
            (int)(a ? lux >> 8 : lux & 255U);
    case CL_CIRCUIT_ANGLE_VALUE:
        return crisp_angle_value(&extended, c, d);
    case CL_CIRCUIT_ANGLE_READ:
        return d ? -1 : crisp_as5600_read(&extended, c);
    case CL_CIRCUIT_OLED_BEGIN:
        oled.bus = 0;
        oled_stdout = 0;
        if (a > 16383 || c > 1 || (!c && d))
            return INVALID;
        oled_pins.scl = a / 128;
        oled_pins.sda = a % 128;
        return c ? crisp_sh1106_canvas_begin(&oled, &oled_bus, b, d) :
            crisp_ssd1306_canvas_begin(&oled, &oled_bus, b);
    case CL_CIRCUIT_OLED_FILL:
        return b || c || d ? INVALID : crisp_ssd1306_canvas_fill(&oled, a);
    case CL_CIRCUIT_OLED_PIXEL:
        return d ? INVALID : crisp_ssd1306_canvas_pixel(&oled, a, b, c);
    case CL_CIRCUIT_OLED_GLYPH:
        if (d > 255) return INVALID;
        octet = (unsigned char)d;
        return crisp_ssd1306_canvas_text(&oled, a, b, (const char *)&octet, 1, c);
    case CL_CIRCUIT_OLED_CONSOLE:
        if (!a && !b && !c && !d) {
            oled_stdout = 0;
            return 0;
        }
        if (a != 1 || !oled.bus || b >= 128 || c >= 64 || d > 1 || lcd_stdout)
            return INVALID;
        oled_x = b;
        oled_y = c;
        oled_ink = d;
        oled_stdout = 1;
        return 0;
    case CL_CIRCUIT_OLED_SHOW:
        return a || b || c || d ? INVALID : crisp_ssd1306_canvas_show(&oled);
    case CL_CIRCUIT_OLED_INIT:
        return d ? INVALID : crisp_ssd1306_init(&extended, c);
    case CL_CIRCUIT_OLED_PUT:
        if (d > 255) return INVALID;
        pins.scl = a / 128;
        pins.sda = a % 128;
        octet = (unsigned char)d;
        return crisp_ssd1306_page(&extended, b, c / 128, c % 128, &octet, 1);
    case CL_CIRCUIT_BMP_START:
        return d ? INVALID : crisp_bmp280_start(&extended, c);
    case CL_CIRCUIT_BMP_READ:
        bmp_ready = 0;
        if (d) return INVALID;
        status = crisp_bmp280_read(&extended, c, &bmp);
        bmp_ready = status == 0;
        return status;
    case CL_CIRCUIT_BMP_VALUE:
        return a || b || c || d ? CRISP_MEASUREMENT_UNAVAILABLE :
            crisp_bmp280_temperature(bmp.centidegrees, bmp_ready);
    case CL_CIRCUIT_BMP_FIELD:
        return !bmp_ready || a > 1 || b || c || d ? -1 :
            (a ? (int)bmp.decapascals : bmp.centidegrees + 4000);
    case CL_CIRCUIT_SENSOR_VALUE:
        return d ? (a == CRISP_SENSOR_MPU6050 ? CRISP_MEASUREMENT_UNAVAILABLE : -1) :
            crisp_sensor_value(&sensors, a, b, c);
    case CL_CIRCUIT_INA219_VALUE:
        return c || d ? CRISP_MEASUREMENT_UNAVAILABLE : crisp_ina219_value(&sensors, a, b);
    case CL_CIRCUIT_SENSOR_BYTE:
        return c || d ? INVALID : crisp_sensor_byte(&sensors, a, b);
    case CL_CIRCUIT_SENSOR_INIT:
    case CL_CIRCUIT_SENSOR_READ:
        if (a > 16383 || d) return INVALID;
        pins.scl = a / 128;
        pins.sda = a % 128;
        return service == CL_CIRCUIT_SENSOR_INIT ? crisp_sensor_init(&extended, c, b) :
            crisp_sensor_read(&extended, c, b, &sensors);
    case CL_CIRCUIT_SERVO:
        status = crisp_servo_duty(b);
        return status < 0 || d ? INVALID : pulse_train(a, status, 20, c);
    case CL_CIRCUIT_NRF24_BEGIN:
        if (!spi_ready || a > 126 || b > CRISP_NRF24_MAX_CHANNEL || c < 1 || c > 2 || d)
            return INVALID;
        nrf24_ready = 0;
        nrf24_ce_pin = a;
        status = request(WIRE_MODE, a, 1, 0, 0);
        if (status) return status;
        nrf24_radio.spi = spi_bus;
        nrf24_radio.ce_context = 0;
        nrf24_radio.set_ce = nrf24_set_ce;
        nrf24_radio.delay_us = 0;
        status = crisp_nrf24_init(&nrf24_radio, b, c);
        if (status) return status;
        status = crisp_nrf24_write_reg(&nrf24_radio, CRISP_NRF24_REG_RX_PW_P0, c);
        if (status) return status;
        status = crisp_nrf24_enable_dynamic_ack(&nrf24_radio, 1);
        if (status) return status;
        status = wait_ms(2);
        if (status) return status;
        nrf24_ready = 1;
        return 0;
    case CL_CIRCUIT_NRF24_CHANNEL:
        return !nrf24_ready || b || c || d ? INVALID : crisp_nrf24_set_channel(&nrf24_radio, a);
    case CL_CIRCUIT_NRF24_LISTEN:
        if (!nrf24_ready || a > 1 || b || c || d) return INVALID;
        return a ? crisp_nrf24_start_listening(&nrf24_radio) : crisp_nrf24_stop_listening(&nrf24_radio);
    case CL_CIRCUIT_NRF24_SEND:
        if (!nrf24_ready || a > 255 || b > 1 || c || d) return INVALID;
        octet = (unsigned char)a;
        return b ? crisp_nrf24_send_no_ack(&nrf24_radio, &octet, 1) :
            crisp_nrf24_send(&nrf24_radio, &octet, 1);
    case CL_CIRCUIT_NRF24_AVAILABLE:
        return !nrf24_ready || a || b || c || d ? INVALID : crisp_nrf24_available(&nrf24_radio, 0);
    case CL_CIRCUIT_NRF24_READ:
        if (!nrf24_ready || a || b || c || d) return INVALID;
        status = crisp_nrf24_read(&nrf24_radio, &octet, 1);
        return status < 1 ? INVALID : (int)octet;
    case CL_CIRCUIT_NRF24_CARRIER:
        return !nrf24_ready || a || b || c || d ? INVALID : crisp_nrf24_carrier_detect(&nrf24_radio);
    default: return INVALID;
    }
}

/* Used by the Circuit Logo compiler's stdout calls. Stderr stays on the
 * console. Ignore line endings so the program can position the LCD cursor. */
int crisp_circuit_fputc(int octet, FILE *stream)
{
    unsigned char value = (unsigned char)octet;
    if (stream == stdout && oled_stdout) {
        if (value != '\r' && value != '\n' && oled_x < 128) {
            clcircuit(CL_CIRCUIT_OLED_GLYPH, oled_x, oled_y, oled_ink, value);
            oled_x += 8;
        }
        return value;
    }
    if (!lcd_stdout || stream != stdout)
        return fputc(octet, stream);
    if (!lcd_stdout_error && value != '\r' && value != '\n')
        lcd_stdout_error = clcircuit(CL_CIRCUIT_LCD_PUT, value, 0, 0, 0);
    return value;
}

int crisp_circuit_fputs(const char *text, FILE *stream)
{
    if ((!lcd_stdout && !oled_stdout) || stream != stdout)
        return fputs(text, stream);
    while (*text)
        crisp_circuit_fputc((unsigned char)*text++, stream);
    return 0;
}

/* ACK EM BASIC CALL marshals all numeric arguments by reference. */
/* ACK BASIC pushes CALL references in reverse order. */
void clbcircuit(int *result, const int *d, const int *c, const int *b, const int *a, const int *service)
{
    *result = clcircuit(*service, *a, *b, *c, *d);
}
