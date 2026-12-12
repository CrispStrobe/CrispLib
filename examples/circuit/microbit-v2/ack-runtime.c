/* SPDX-License-Identifier: MIT */
#if defined(CRISP_MICROBIT_SENSOR_SNAPSHOTS) || defined(CRISP_MICROBIT_I2C_PERIPHERALS)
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

#endif

void microbit_startup(void)
{
    sensor_console_init();
    if (crisp_microbit_i2c_init()) {
#ifdef CRISP_MICROBIT_I2C_PERIPHERALS
        i2cerror();
#else
        sensorreport(1);
#endif
    }
}
#else
void microbit_startup(void) {}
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
