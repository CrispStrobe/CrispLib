/* SPDX-License-Identifier: MIT */
#ifdef CRISP_MICROBIT_NATIVE_LESSON
#include "sensor-console.h"

static void lesson_line(const char *line)
{
    while (*line) sensor_console_byte((unsigned char)*line++);
}

void clreport(int status)
{
#ifdef CRISP_MICROBIT_BASIC_GPIO
    lesson_line(status ? "GPIO ERROR\n" : "GPIO OK\n");
#else
    lesson_line(status ? "BUS ERROR\n" : "BUS OK\n");
#endif
}

void clbreport(const int *status) { clreport(*status); }

#ifdef CRISP_MICROBIT_BASIC_GPIO
void clstep(int phase)
{
    switch (phase) {
    case 1: lesson_line("PRESS\n"); break;
    case 2: lesson_line("RELEASE\n"); break;
    case 6: lesson_line("PRESSED\n"); break;
    case 7: lesson_line("RELEASED\n"); break;
    default: clreport(1);
    }
}

void clbstep(const int *phase) { clstep(*phase); }
#endif

void _asnpca(char *array, int width, const char *literal, int length)
{
    int index;
    for (index = 0; index < width; ++index)
        array[index] = index < length ? literal[index] : ' ';
}

void microbit_startup(void)
{
    int status;
#if defined(CRISP_MICROBIT_SERVO) || defined(CRISP_MICROBIT_BASIC_GPIO)
    extern int crisp_microbit_gpio_init(void);
#else
    extern int crisp_microbit_i2c_init(void);
#endif
    sensor_console_init();
#if defined(CRISP_MICROBIT_SERVO) || defined(CRISP_MICROBIT_BASIC_GPIO)
    status = crisp_microbit_gpio_init();
#else
    status = crisp_microbit_i2c_init();
#endif
    if (status) clreport(status);
}
#else
#if defined(CRISP_MICROBIT_KEYPAD) || defined(CRISP_MICROBIT_GPIO_PERIPHERALS)
#include "sensor-console.h"

static void serial_line(const char *text)
{
    while (*text)
        sensor_console_byte((unsigned char)*text++);
}

#ifdef CRISP_MICROBIT_KEYPAD
void keyreport(int status)
{
    const char *line = status == 2 ? "MULTIPLE KEYS\n" : status == 3 ? "KEY RELEASED\n" :
        status == 4 ? "KEY HELD\n" : "KEYPAD ERROR\n";
    serial_line(line);
}

void clbkeyreport(const int *status) { keyreport(*status); }
#else
void clreport(int status)
{
    if (status == 2)
        serial_line("LIVE OK\n");
    serial_line(status == 1 ? "BUS ERROR\n" : "BUS OK\n");
}
void clbreport(const int *status) { clreport(*status); }
#endif
extern int crisp_microbit_gpio_init(void);

void microbit_startup(void)
{
    sensor_console_init();
    if (crisp_microbit_gpio_init())
        serial_line("GPIO INIT ERROR\n");
}
#elif defined(CRISP_MICROBIT_EXTENDED_I2C) || defined(CRISP_MICROBIT_SENSOR_SNAPSHOTS) || defined(CRISP_MICROBIT_I2C_PERIPHERALS) || defined(CRISP_MICROBIT_SPI_SENSORS)
#include "sensor-console.h"

extern int crisp_microbit_i2c_init(void);

static void serial_line(const char *text)
{
    while (*text)
        sensor_console_byte((unsigned char)*text++);
}

#ifdef CRISP_MICROBIT_I2C_PERIPHERALS
static void i2creport(int status)
{
    serial_line(status == 2 ? "I2C HELD\n" : status ? "I2C ERROR\n" : "I2C OK\n");
}

void clbi2creport(const int *status) { i2creport(*status); }
void i2cok(void) { i2creport(0); }
void i2cheld(void) { i2creport(2); }
void i2cerror(void) { i2creport(1); }

/* Provide packed literal assignment without importing the Pascal runtime. */
void _asnpca(char *array, int width, const char *literal, int length)
{
    int index;
    for (index = 0; index < width; ++index)
        array[index] = index < length ? literal[index] : ' ';
}
#elif defined(CRISP_MICROBIT_SPI_SENSORS)
void busok(void) { serial_line("BUS OK\n"); }
void buserror(void) { serial_line("BUS ERROR\n"); }
void clbbusreport(const int *status)
{
    if (*status)
        buserror();
    else
        busok();
}
#else
void sensorreport(int status)
{
    char fault[] = "SENSOR FAULT -0\n";
    const char *text = status ? "SENSOR ERROR\n" : "SENSOR OK\n";
    if (status >= -9 && status < 0) {
        fault[14] = '0' - status;
        text = fault;
    }
    serial_line(text);
}

void clbsensorreport(const int *status) { sensorreport(*status); }

#ifdef CRISP_MICROBIT_EXTENDED_I2C
void clreport(int status) { sensorreport(status); }
void clbreport(const int *status) { sensorreport(*status); }
#endif

#endif

void microbit_startup(void)
{
    sensor_console_init();
    if (crisp_microbit_i2c_init()) {
#ifdef CRISP_MICROBIT_I2C_PERIPHERALS
        i2cerror();
#elif defined(CRISP_MICROBIT_SPI_SENSORS)
        buserror();
#else
        sensorreport(1);
#endif
    }
}
#else
void microbit_startup(void) {}
#endif
#endif
void _exit(int status) { (void)status; for (;;) {} }
void _hlt(int status) { _exit(status); }

#ifdef ACK_BASIC
int _errsym, _erlsym;
void _ini_trp(void) {}
void _goto_err(void) { _exit(1); }
void _setchan(int channel) { if (channel != 0 && channel != -1) _exit(1); }
#else
void _ini(char **args, int count, void *files, void *main_frame)
{
    (void)args;
    (void)count;
    (void)files;
    (void)main_frame;
}
#endif
