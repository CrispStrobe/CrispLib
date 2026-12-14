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

void clreport(int status)
{
#if defined(CRISP_ACK_BMP280)
    const char *line = status ? "SENSOR ERROR\n" : "SENSOR OK\n";
#elif defined(CRISP_ACK_LCD20)
    const char *line = status ? "LCD ERROR\n" : "LCD OK\n";
#elif defined(CRISP_ACK_SERVO)
    const char *line = status ? "SERVO ERROR\n" : "SERVO OK\n";
#else
    const char *line = status ? "OLED ERROR\n" : "OLED OK\n";
#endif
    while (*line) putchar((unsigned char)*line++);
    _hlt(status);
}
