/* SPDX-License-Identifier: MIT */
#include <fcntl.h>
#include <unistd.h>
#include <crisp/circuit.h>
#include <crisp/gpio.h>
#include <crisp/hd44780.h>

enum wire_operation {
    WIRE_MODE = 1, WIRE_WRITE, WIRE_READ, WIRE_WAIT, WIRE_I2C_READ, WIRE_I2C_WRITE
};

enum { INVALID = -1, UNAVAILABLE = -5 };
static int descriptor = -1;

static void put16(unsigned char *bytes, int value)
{
    unsigned v = (unsigned)value;
    bytes[0] = (unsigned char)v;
    bytes[1] = (unsigned char)(v >> 8);
}

static int request(int operation, int a, int b, int c, int d)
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

int clcircuit(int service, int a, int b, int c, int d)
{
    struct pin_pair pins;
    struct crisp_i2c_byte_bus bus;
    int status;

    /* Narrow values before marshalling, even when the guest has wide ints. */
    if (a < 0 || a > 32767 || b < 0 || b > 32767 || c < 0 || c > 32767 || d < 0 || d > 32767)
        return INVALID;

    switch (service) {
    case CL_CIRCUIT_MODE: return c || d ? INVALID : request(WIRE_MODE, a, b, 0, 0);
    case CL_CIRCUIT_WRITE: return c || d ? INVALID : write_pin(a, b);
    case CL_CIRCUIT_READ: return b || c || d ? INVALID : request(WIRE_READ, a, 0, 0, 0);
    case CL_CIRCUIT_WAIT: return b || c || d ? INVALID : wait_ms(a);
    case CL_CIRCUIT_DEBOUNCE: return d ? INVALID : crisp_gpio_debounce(a, b, c);
    case CL_CIRCUIT_PWM: return pulse_train(a, b, c, d);
    case CL_CIRCUIT_MOTOR: return motor(a, b, c, d);
    case CL_CIRCUIT_PCF_READ:
    case CL_CIRCUIT_PCF_WRITE:
        pins.scl = a;
        pins.sda = b;
        bus.context = &pins;
        bus.write_byte = i2c_write;
        bus.read_byte = i2c_read;
        if (service == CL_CIRCUIT_PCF_WRITE)
            return crisp_pcf8574_write(&bus, c, d);
        return d ? INVALID : crisp_pcf8574_read(&bus, c);
    case CL_CIRCUIT_LCD_INIT:
        lcd_ready = 0;
        lcd_pins.scl = a;
        lcd_pins.sda = b;
        lcd.address = c;
        lcd.backlight = d;
        status = crisp_hd44780_init(&lcd);
        lcd_ready = status == 0;
        return status;
    case CL_CIRCUIT_LCD_SEEK:
        return !lcd_ready || c || d ? INVALID : crisp_hd44780_seek(&lcd, a, b);
    case CL_CIRCUIT_LCD_PUT:
        return !lcd_ready || b || c || d ? INVALID : crisp_hd44780_put(&lcd, a);
    case CL_CIRCUIT_LCD_CLEAR:
        return !lcd_ready || a || b || c || d ? INVALID : crisp_hd44780_clear(&lcd);
    default: return INVALID;
    }
}

/* ACK EM BASIC CALL marshals all numeric arguments by reference. */
/* ACK BASIC pushes CALL references in reverse order. */
void clbcircuit(int *result, const int *d, const int *c, const int *b, const int *a, const int *service)
{
    *result = clcircuit(*service, *a, *b, *c, *d);
}
