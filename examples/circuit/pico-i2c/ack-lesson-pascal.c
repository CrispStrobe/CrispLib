/* SPDX-License-Identifier: MIT */
extern int putchar(int character);

void _ini(char **args, int count, void *files, void *main_frame)
{
    (void)args;
    (void)count;
    (void)files;
    (void)main_frame;
}

void _asnpca(char *array, int width, const char *literal, int length)
{
    int index;
    for (index = 0; index < width; ++index)
        array[index] = index < length ? literal[index] : ' ';
}

void _hlt(int status)
{
    (void)status;
    for (;;) {}
}

static void write_line(const char *line)
{
    while (*line) putchar((unsigned char)*line++);
}

#ifdef CRISP_ACK_GPIO_MOTOR
void clstep(int phase)
{
    static const char *const lines[] = {"PRESS\n", "RELEASE\n", "PWM\n", "MOTOR\n"};
    write_line(lines[phase - 1]);
}
#endif

#ifdef CRISP_ACK_I2C_PERIPHERALS
void cli2ctimeout(void)
{
    write_line("I2C TIMEOUT\n");
}
#endif

void clreport(int status)
{
#if defined(CRISP_ACK_BMP280) || defined(CRISP_ACK_EXTENDED_I2C)
    const char *line = status ? "SENSOR ERROR\n" : "SENSOR OK\n";
#elif defined(CRISP_ACK_LCD20)
    const char *line = status ? "LCD ERROR\n" : "LCD OK\n";
#elif defined(CRISP_ACK_I2C_PERIPHERALS)
    const char *line = status == 2 ? "I2C HELD\n" : status ? "I2C ERROR\n" : "I2C OK\n";
#elif defined(CRISP_ACK_SPI_SENSORS) || defined(CRISP_ACK_BUS)
    const char *line = status ? "BUS ERROR\n" : "BUS OK\n";
#elif defined(CRISP_ACK_SNAPSHOT_WORKBENCH)
    const char *line;
    switch (status) {
    case 0: line = "SENSOR OK\n"; break;
    case -7: line = "SENSOR FAULT -7\n"; break;
    case -8: line = "SENSOR FAULT -8\n"; break;
    case -9: line = "SENSOR FAULT -9\n"; break;
    default: line = "SENSOR ERROR\n"; break;
    }
#elif defined(CRISP_ACK_SENSOR_SNAPSHOTS)
    const char *line;
    switch (status) {
    case 0: line = "SENSOR OK\n"; break;
    case -7: line = "SENSOR ID\n"; break;
    case -8: line = "SENSOR READY\n"; break;
    case -9: line = "SENSOR CRC\n"; break;
    default: line = "SENSOR ERROR\n"; break;
    }
#elif defined(CRISP_ACK_GPIO_MOTOR)
    const char *line = status ? "GPIO ERROR\n" : "GPIO OK\n";
#elif defined(CRISP_ACK_SERVO)
    const char *line = status ? "SERVO ERROR\n" : "SERVO OK\n";
#else
    const char *line = status ? "OLED ERROR\n" : "OLED OK\n";
#endif
    write_line(line);
    _hlt(status);
}
