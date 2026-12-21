/* SPDX-License-Identifier: MIT */
#include <crisp/circuit.h>
#include <crisp/circuit_devices.h>
#define CRISP_MEASURE_ADC
#define CRISP_MEASURE_DAC
#define CRISP_MEASURE_LIGHT
#define CRISP_MEASURE_ANGLE
#define CRISP_MEASURE_BMP280
#include <crisp/circuit_gadgets.h>
#include <crisp/hd44780.h>
#include <crisp/i2c_sensors.h>
#include <crisp/i2c_device_circuit.h>
#include <crisp/rp2040_i2c.h>
#include <crisp/rp2040_circuit.h>
#include <crisp/rp2040_spi.h>
#include <crisp/rp2040_servo.h>
#include "circuit_backend.h"
#ifdef CRISP_RP2040_L293D
#include <crisp/l293d_circuit.h>
#include "gpio_mmio.h"
#endif

static int board_ready;
static struct crisp_i2c_gpio gpio;
static struct crisp_i2c_bus bus;
static struct crisp_i2c_byte_bus byte_bus;
#ifdef CRISP_RP2040_OLED
#define SCL gpio.scl
#define SDA gpio.sda
#define CRISP_OLED_EXTERNAL_BUS
#define clcircuit oled_service
#include "../../core/oled-canvas-circuit.h"
#undef clcircuit
#undef SCL
#undef SDA
#endif
#ifdef CRISP_RP2040_OLED_STDOUT
extern void crisp_rp2040_oled_stdout_route(int enable);
#endif
static struct crisp_hd44780 lcd;
static unsigned char rtc_fields[CRISP_RTC_FIELDS];
static int lcd_ready, rtc_ready;
static enum crisp_hd44780_geometry lcd_geometry;
#ifdef CRISP_RP2040_LCD_STDOUT
#include "../../core/lcd-console.h"
static struct crisp_lcd_console lcd_console;
extern void crisp_rp2040_lcd_stdout_route(int enable);

int crisp_lcd_console_write(const char *text, int length)
{
    return lcd_console_write(&lcd_console, &lcd, text, length);
}

static void reset_lcd_console(void)
{
    if (lcd_console.active)
        crisp_rp2040_lcd_stdout_route(0);
    lcd_console.active = lcd_console.error = 0;
}
#endif

static struct crisp_rp2040_spi spi_pins;
static struct crisp_spi_bus spi;
static unsigned lux;
static int lux_ready;
static struct crisp_bmp280_sample bmp;
static int bmp_ready;
static struct crisp_sensor_sample sensors;
static struct i2c_device_state i2c_devices;

static int uses_spi(int pin)
{
    return spi.transfer && (pin == spi_pins.clock || pin == spi_pins.mosi ||
        pin == spi_pins.select || pin == spi_pins.miso);
}

static int uses_i2c(int pin)
{
    return bus.exchange && (pin == gpio.scl || pin == gpio.sda);
}

#ifdef CRISP_RP2040_L293D
static int motor_pin(int pin)
{
    return pin >= 2 && rp2040_gpio_usable(pin) && !uses_spi(pin) && !uses_i2c(pin);
}
#endif

int crisp_rp2040_circuit_init(void)
{
    int status;
    if (board_ready)
        return 0;
    status = crisp_rp2040_clock_init();
    board_ready = status == 0;
    return status;
}

static int begin_lcd(int address, int backlight, enum crisp_hd44780_geometry geometry)
{
    int status;
#ifdef CRISP_RP2040_LCD_STDOUT
    reset_lcd_console();
#endif
    lcd.bus = &byte_bus;
    lcd.address = address;
    lcd.backlight = backlight;
    lcd.delay_ms = bus.delay_ms;
    status = crisp_hd44780_init(&lcd);
    lcd_ready = status == 0;
    lcd_geometry = geometry;
    return status;
}

int crisp_rp2040_i2c_circuit_init(int scl, int sda)
{
    int status;
    if (uses_spi(scl) || uses_spi(sda))
        return CRISP_I2C_GPIO_INVALID;
    status = crisp_rp2040_i2c_init(&gpio, scl, sda, &bus, &byte_bus);
    if (!status) {
        int device;
        board_ready = 1;
        i2c_devices.rtc_selected = i2c_devices.rtc_ready = 0;
        for (device = 0; device < I2C_DEVICE_COUNT; ++device)
            i2c_devices.ready[device] = 0;
        lcd_ready = rtc_ready = lux_ready = bmp_ready = sensors.count = 0;
#ifdef CRISP_RP2040_LCD_STDOUT
        reset_lcd_console();
#endif
    }
    return status;
}

int clcircuit(int service, int a, int b, int c, int d)
{
    int status, temperature;
    unsigned char octet;
    if (service == CL_CIRCUIT_TMP36_FROM_MV)
        return crisp_gpio_peripheral_service(service, a, b, c, d);
    if (service == CL_CIRCUIT_SENSOR_INIT || service == CL_CIRCUIT_SENSOR_READ)
        sensors.count = 0;
    if (!board_ready || a < 0 || a > 32767 || b < 0 || b > 32767 ||
        c < 0 || c > 32767 || d < 0 || d > 32767)
        return service == CL_CIRCUIT_BMP_VALUE ||
            (service == CL_CIRCUIT_SENSOR_VALUE && a == CRISP_SENSOR_MPU6050) ?
            CRISP_MEASUREMENT_UNAVAILABLE : CRISP_I2C_GPIO_INVALID;

    switch (service) {
#ifdef CRISP_RP2040_OLED
    case CL_CIRCUIT_OLED_BEGIN:
    case CL_CIRCUIT_OLED_FILL:
    case CL_CIRCUIT_OLED_PIXEL:
    case CL_CIRCUIT_OLED_GLYPH:
    case CL_CIRCUIT_OLED_SHOW:
    case CL_CIRCUIT_OLED_CONSOLE:
        status = oled_service(service, a, b, c, d);
#ifdef CRISP_RP2040_OLED_STDOUT
        if (!status && service == CL_CIRCUIT_OLED_CONSOLE)
            crisp_rp2040_oled_stdout_route(a);
        if (!status && service == CL_CIRCUIT_OLED_BEGIN)
            crisp_rp2040_oled_stdout_route(0);
#endif
        return status;
#endif
    case CL_CIRCUIT_SHIFT595:
    case CL_CIRCUIT_SHIFT165:
    case CL_CIRCUIT_SEGMENT595:
    case CL_CIRCUIT_SEGMENT595_POINT:
    case CL_CIRCUIT_KEYPAD4:
    case CL_CIRCUIT_TMP36_DECI_C:
    case CL_CIRCUIT_TMP36_MV:
        return crisp_gpio_peripheral_service(service, a, b, c, d);
    case CL_CIRCUIT_MODE:
    case CL_CIRCUIT_WRITE:
    case CL_CIRCUIT_BUTTON_POLL:
    case CL_CIRCUIT_READ:
    case CL_CIRCUIT_PWM:
        if (uses_i2c(a) || uses_spi(a))
            return CRISP_I2C_GPIO_INVALID;
        return crisp_rp2040_gpio_service(service, a, b, c, d);
    case CL_CIRCUIT_MOTOR:
        if (uses_i2c(a) || uses_spi(a) || uses_i2c(b) || uses_spi(b) || uses_i2c(c) || uses_spi(c))
            return CRISP_I2C_GPIO_INVALID;
        return crisp_rp2040_gpio_service(service, a, b, c, d);
#ifdef CRISP_RP2040_L293D
    case CL_CIRCUIT_L293D_BEGIN:
        return d || !motor_pin(a) || !motor_pin(b) || !motor_pin(c) ?
            CRISP_I2C_GPIO_INVALID : crisp_l293d_begin(a, b, c);
    case CL_CIRCUIT_L293D_COMMAND:
        return c || d ? CRISP_I2C_GPIO_INVALID : crisp_l293d_command(a, b);
#endif
    case CL_CIRCUIT_WAIT:
        if (bus.delay_ms)
            return b || c || d ? CRISP_I2C_GPIO_INVALID : bus.delay_ms(bus.context, a);
        return crisp_rp2040_gpio_service(service, a, b, c, d);
    case CL_CIRCUIT_DIGITAL_VALUE:
    case CL_CIRCUIT_DEBOUNCE:
        return crisp_rp2040_gpio_service(service, a, b, c, d);
    case CL_CIRCUIT_SPI_PINS:
        if (uses_i2c(a) || uses_i2c(b) || uses_i2c(c) || uses_i2c(d))
            return CRISP_I2C_GPIO_INVALID;
        return crisp_rp2040_spi_bind(&spi_pins, &spi, a, b, c, d);
    case CL_CIRCUIT_MATRIX_INIT:
        return b || c || d ? CRISP_I2C_GPIO_INVALID : crisp_max7219_init(&spi, a);
    case CL_CIRCUIT_MATRIX_FILL:
        return b || c || d ? CRISP_I2C_GPIO_INVALID : crisp_max7219_fill(&spi, a);
    case CL_CIRCUIT_MATRIX_WRITE:
        return c || d ? CRISP_I2C_GPIO_INVALID : crisp_max7219_write(&spi, a, b);
#ifdef CRISP_MAX7219_PAIR
    case CL_CIRCUIT_MATRIX_PAIR_INIT:
        return c || d ? CRISP_I2C_GPIO_INVALID : crisp_max7219_pair_init(&spi, a, b);
    case CL_CIRCUIT_MATRIX_PAIR_WRITE:
        return d ? CRISP_I2C_GPIO_INVALID : crisp_max7219_pair_write(&spi, a, b, c);
#endif
    case CL_CIRCUIT_ADC_MV:
        if (b < 1 || b > 5500 || c || d) return -1;
        return crisp_adc_scale_mv(crisp_mcp3008_read(&spi, a, 1), b);
    case CL_CIRCUIT_ADC_READ:
        return c || d ? CRISP_I2C_GPIO_INVALID : crisp_mcp3008_read(&spi, a, b);
    case CL_CIRCUIT_SERVO:
        return d || uses_i2c(a) || uses_spi(a) ? CRISP_I2C_GPIO_INVALID : crisp_rp2040_servo_pulses(a, b, c);
    default:
        break;
    }

    if (!bus.exchange)
        return CRISP_I2C_GPIO_INVALID;

    switch (service) {
    case CL_CIRCUIT_DS1307_SELECT:
        if (a != gpio.scl || b != gpio.sda) {
            i2c_devices.rtc_selected = 0;
            return CRISP_I2C_GPIO_INVALID;
        }
        return i2c_device_service(&i2c_devices, &bus, service, a, b, c, d);
    case CL_CIRCUIT_DS1307_SAMPLE:
        if (a != gpio.scl || b != gpio.sda) {
            i2c_devices.rtc_ready = 0;
            return CRISP_I2C_GPIO_INVALID;
        }
        return i2c_device_service(&i2c_devices, &bus, service, a, b, c, d);
    case CL_CIRCUIT_MCP23017_CONFIGURE:
    case CL_CIRCUIT_MCP23017_WRITE:
    case CL_CIRCUIT_MCP23017_READ:
        if (a != gpio.scl * 128 + gpio.sda)
            return CRISP_I2C_GPIO_INVALID;
        return i2c_device_service(&i2c_devices, &bus, service, a, b, c, d);
    case CL_CIRCUIT_I2C_MEASURE_CONTROL:
    case CL_CIRCUIT_I2C_MEASURE_SAMPLE:
        if (a != gpio.scl * 128 + gpio.sda) {
            if (c < I2C_DEVICE_COUNT) i2c_devices.ready[c] = 0;
            return CRISP_I2C_GPIO_INVALID;
        }
        return i2c_device_service(&i2c_devices, &bus, service, a, b, c, d);
    case CL_CIRCUIT_DS1307_SET:
    case CL_CIRCUIT_DS1307_FIELD:
    case CL_CIRCUIT_I2C_MEASURE_VALUE:
        return i2c_device_service(&i2c_devices, &bus, service, a, b, c, d);
    case CL_CIRCUIT_LCD_BEGIN:
        if (a != gpio.scl * 128 + gpio.sda || (c != CRISP_LCD_16X2 && c != CRISP_LCD_20X4))
            return CRISP_I2C_GPIO_INVALID;
        return begin_lcd(b, d, (enum crisp_hd44780_geometry)c);
#ifdef CRISP_RP2040_LCD_STDOUT
    case CL_CIRCUIT_LCD_STDOUT:
        if (b || c || d || a > 1 || (a && !lcd_ready))
            return CRISP_I2C_GPIO_INVALID;
        status = lcd_console_select(&lcd_console, a);
        crisp_rp2040_lcd_stdout_route(a);
        return status;
#endif
    case CL_CIRCUIT_LCD_SEEK:
        return !lcd_ready || c || d ? CRISP_I2C_GPIO_INVALID :
            crisp_hd44780_seek_geometry(&lcd, lcd_geometry, a, b);
    case CL_CIRCUIT_LCD_PUT:
        return !lcd_ready || b || c || d ? CRISP_I2C_GPIO_INVALID : crisp_hd44780_put(&lcd, a);
    case CL_CIRCUIT_LCD_BACKLIGHT:
        return !lcd_ready || b || c || d ? CRISP_I2C_GPIO_INVALID : crisp_hd44780_backlight(&lcd, a);
    case CL_CIRCUIT_LCD_CLEAR:
        return !lcd_ready || a || b || c || d ? CRISP_I2C_GPIO_INVALID : crisp_hd44780_clear(&lcd);
    case CL_CIRCUIT_RTC_FIELD:
        return !rtc_ready || a >= CRISP_RTC_FIELDS || b || c || d ?
            CRISP_I2C_GPIO_INVALID : rtc_fields[a];
    case CL_CIRCUIT_BMP_VALUE:
        return a || b || c || d ? CRISP_MEASUREMENT_UNAVAILABLE :
            crisp_bmp280_temperature(bmp.centidegrees, bmp_ready);
    case CL_CIRCUIT_BMP_FIELD:
        return !bmp_ready || a > 1 || b || c || d ? -1 :
            (a ? (int)bmp.decapascals : bmp.centidegrees + 4000);
    case CL_CIRCUIT_LIGHT_LUX_PART:
        return crisp_circuit_lux_part(lux, lux_ready, a, b, c, d);
    case CL_CIRCUIT_LIGHT_BYTE:
        return !lux_ready || a > 1 || b || c || d ? CRISP_I2C_GPIO_INVALID :
            (int)(a ? lux >> 8 : lux & 255U);
    case CL_CIRCUIT_SENSOR_VALUE:
        return d ? (a == CRISP_SENSOR_MPU6050 ? CRISP_MEASUREMENT_UNAVAILABLE : -1) :
            crisp_sensor_value(&sensors, a, b, c);
    case CL_CIRCUIT_INA219_VALUE:
        return c || d ? CRISP_MEASUREMENT_UNAVAILABLE : crisp_ina219_value(&sensors, a, b);
    case CL_CIRCUIT_SENSOR_BYTE:
        return c || d ? CRISP_I2C_GPIO_INVALID : crisp_sensor_byte(&sensors, a, b);
    case CL_CIRCUIT_SENSOR_INIT:
    case CL_CIRCUIT_SENSOR_READ:
        if (a != gpio.scl * 128 + gpio.sda || d)
            return CRISP_I2C_GPIO_INVALID;
        return service == CL_CIRCUIT_SENSOR_INIT ? crisp_sensor_init(&bus, c, b) :
            crisp_sensor_read(&bus, c, b, &sensors);
    case CL_CIRCUIT_OLED_PUT:
        if (a != gpio.scl * 128 + gpio.sda || d > 255)
            return CRISP_I2C_GPIO_INVALID;
        octet = (unsigned char)d;
        return crisp_ssd1306_page(&bus, b, c / 128, c % 128, &octet, 1);
    case CL_CIRCUIT_EEPROM_READ:
    case CL_CIRCUIT_EEPROM_WRITE:
        if (a != gpio.scl * 128 + gpio.sda)
            return CRISP_I2C_GPIO_INVALID;
        if (service == CL_CIRCUIT_EEPROM_WRITE)
            return crisp_at24c02_write(&bus, b, c, d);
        return d ? CRISP_I2C_GPIO_INVALID : crisp_at24c02_read(&bus, b, c);
    case CL_CIRCUIT_DAC_MV:
        if (a != gpio.scl * 128 + gpio.sda) return CRISP_I2C_GPIO_INVALID;
        status = crisp_dac_code_mv(c, d);
        return status < 0 ? status : crisp_mcp4725_write(&bus, b, status);
    default:
        if (a != gpio.scl || b != gpio.sda)
            return CRISP_I2C_GPIO_INVALID;
    }

    switch (service) {
    case CL_CIRCUIT_PCF_READ:
        return d ? CRISP_I2C_GPIO_INVALID : crisp_pcf8574_read(&byte_bus, c);
    case CL_CIRCUIT_PCF_WRITE:
        return crisp_pcf8574_write(&byte_bus, c, d);
    case CL_CIRCUIT_LCD_INIT:
        return begin_lcd(c, d, CRISP_LCD_16X2);
    case CL_CIRCUIT_RTC_SNAPSHOT:
        if (c || d) return CRISP_I2C_GPIO_INVALID;
        status = crisp_ds3231_snapshot(&bus, rtc_fields);
        rtc_ready = status == 0;
        return status;
    case CL_CIRCUIT_RTC_SET:
        return crisp_ds3231_set_field(&bus, c, d);
    case CL_CIRCUIT_RTC_PROPERTY:
        if (d || c > 2) return CRISP_I2C_GPIO_INVALID;
        if (c == 0) return crisp_ds3231_oscillator_stopped(&bus);
        if (c == 2) return crisp_ds3231_clear_oscillator_flag(&bus);
        status = crisp_ds3231_temperature(&bus, &temperature);
        return status ? status : temperature + 512;
    case CL_CIRCUIT_BMP_START:
        return d ? CRISP_I2C_GPIO_INVALID : crisp_bmp280_start(&bus, c);
    case CL_CIRCUIT_BMP_READ:
        bmp_ready = 0;
        if (d) return CRISP_I2C_GPIO_INVALID;
        status = crisp_bmp280_read(&bus, c, &bmp);
        bmp_ready = status == 0;
        return status;
    case CL_CIRCUIT_LIGHT_START:
        return d ? CRISP_I2C_GPIO_INVALID : crisp_bh1750_start(&bus, c);
    case CL_CIRCUIT_LIGHT_READ:
        lux_ready = 0;
        if (d) return CRISP_I2C_GPIO_INVALID;
        status = crisp_bh1750_lux(&bus, c, &lux);
        lux_ready = status == 0;
        return status;
    case CL_CIRCUIT_ANGLE_VALUE:
        return crisp_angle_value(&bus, c, d);
    case CL_CIRCUIT_ANGLE_READ:
        return d ? -1 : crisp_as5600_read(&bus, c);
    case CL_CIRCUIT_OLED_INIT:
        return d ? CRISP_I2C_GPIO_INVALID : crisp_ssd1306_init(&bus, c);
    case CL_CIRCUIT_DAC_WRITE:
        return crisp_mcp4725_write(&bus, c, d);
    case CL_CIRCUIT_DAC_READ:
        return d ? CRISP_I2C_GPIO_INVALID : crisp_mcp4725_read(&bus, c);
    default:
        return CRISP_I2C_GPIO_INVALID;
    }
}
