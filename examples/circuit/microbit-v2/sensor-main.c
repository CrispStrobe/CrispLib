/* SPDX-License-Identifier: MIT */
#include <stdio.h>
#include "sensor-console.h"

extern int crisp_microbit_i2c_init(void);
extern int crisp_microbit_program(void);

int _write(int fd, const char *text, int length)
{
    int index;
    if (fd != 1 && fd != 2)
        return -1;
    for (index = 0; index < length; ++index)
        sensor_console_byte((unsigned char)text[index]);
    return length;
}

int main(void)
{
    int status;
    sensor_console_init();
    if (crisp_microbit_i2c_init())
        return 1;
    status = crisp_microbit_program();
    fflush(stdout);
    return status;
}
