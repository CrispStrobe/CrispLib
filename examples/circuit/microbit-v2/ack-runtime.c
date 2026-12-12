/* SPDX-License-Identifier: MIT */
#ifdef CRISP_MICROBIT_SENSOR_SNAPSHOTS
#include "sensor-console.h"

extern int crisp_microbit_i2c_init(void);

void sensorreport(int status)
{
    char fault[] = "SENSOR FAULT -0\n";
    const char *text = status ? "SENSOR ERROR\n" : "SENSOR OK\n";
    if (status >= -9 && status < 0) {
        fault[14] = '0' - status;
        text = fault;
    }
    while (*text)
        sensor_console_byte((unsigned char)*text++);
}

void clbsensorreport(const int *status) { sensorreport(*status); }

void microbit_startup(void)
{
    sensor_console_init();
    if (crisp_microbit_i2c_init())
        sensorreport(1);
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
