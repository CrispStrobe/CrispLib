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
    const char *line = status ? "OLED ERROR\n" : "OLED OK\n";
    while (*line) putchar((unsigned char)*line++);
    _hlt(status);
}
